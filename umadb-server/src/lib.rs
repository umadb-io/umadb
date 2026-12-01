use futures::Stream;
use std::fs;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::LazyLock;
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, oneshot, watch, Notify, Semaphore};

use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::{Identity, ServerTlsConfig};
use tonic::{Request, Response, Status, transport::Server};
pub use umadb_core::mvcc::{DEFAULT_DB_FILENAME, DEFAULT_PAGE_SIZE, Mvcc, StorageOptions};
pub use umadb_core::pager::ReadMethod;
use umadb_dcb::{DcbError, DcbEvent, DcbQuery, DcbResult, TrackingInfo};

use handler::UmaDbServerRequestHandler;
use std::convert::Infallible;
use std::future::Future;
use std::task::{Context, Poll};
use tonic::codegen::http;
use tonic::server::NamedService;
use tonic::transport::server::TcpIncoming;
use prost::Message;
use umadb_core::db::UmaDb;
use umadb_proto::{connection_window_bytes, div_2_ceil_u32, max_message_bytes, mul_1_2_nearest_usize, status_from_dcb_error, stream_response_channel_depth, PROTOCOL_VERSION};

mod handler;

// Server options
#[derive(Clone, Debug)]
pub struct ServerOptions {
    pub listen_addr: String,
    pub tls: Option<ServerTlsOptions>,
    pub api_key: Option<String>,
    pub storage: StorageOptions,
}

// Server TLS configuration
#[derive(Clone, Debug)]
pub struct ServerTlsOptions {
    pub cert_pem: Vec<u8>,
    pub key_pem: Vec<u8>,
}

impl ServerTlsOptions {
    pub fn from_path_strings(
        cert_path: Option<String>,
        key_path: Option<String>,
    ) -> Result<Option<Self>, Box<dyn std::error::Error>> {
        match (cert_path, key_path) {
            (Some(cert_path), Some(key_path)) => {
                let cert_pem = read_file(cert_path.clone(), "TLS certificate")?;
                let key_pem = read_file(key_path.clone(), "TLS key")?;
                Ok(Some(ServerTlsOptions { cert_pem, key_pem }))
            }
            (None, None) => Ok(None),
            _ => Err("both cert_path and key_path must be provided for TLS".into()).into(),
        }
    }
}

fn read_file(path: String, purpose: &str) -> Result<Vec<u8>, Box<dyn std::error::Error>> {
    Ok(
        fs::read(path.clone()).map_err(|e| -> Box<dyn std::error::Error> {
            format!("failed to open {purpose} file '{path}': {}", e).into()
        })?,
    )
}

/// A guard that sends a signal through a oneshot channel when dropped.
struct CancellationGuard(Option<oneshot::Sender<()>>);

impl Drop for CancellationGuard {
    fn drop(&mut self) {
        if let Some(tx) = self.0.take() {
            let _ = tx.send(());
        }
    }
}

// This is just to maintain compatibility for the very early unversioned API (pre-v1).
#[derive(Clone, Debug)]
pub struct PathRewriterService<S> {
    inner: S,
}

impl<S> tower::Service<http::Request<tonic::body::Body>> for PathRewriterService<S>
where
    S: tower::Service<
            http::Request<tonic::body::Body>,
            Response = http::Response<tonic::body::Body>,
            Error = Infallible,
        > + Clone
        + Send
        + 'static,
    S::Future: Send + 'static,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future =
        Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send + 'static>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, mut req: http::Request<tonic::body::Body>) -> Self::Future {
        let uri = req.uri().clone();
        let path = uri.path();

        // Check and rewrite the path string first
        if path.starts_with("/umadb.UmaDBService/") {
            let new_path_str = path.replace("/umadb.UmaDBService/", "/umadb.v1.DCB/");

            // Use the existing authority and scheme if present, otherwise default to a simple path-only URI structure
            // which is often safer than hardcoded hostnames in internal systems.
            let new_uri = if let (Some(scheme), Some(authority)) = (uri.scheme(), uri.authority()) {
                // If we have all components, try to build the full URI
                http::Uri::builder()
                    .scheme(scheme.clone())
                    .authority(authority.clone())
                    .path_and_query(new_path_str.as_str())
                    .build()
                    .ok() // Convert the final build Result into an Option
            } else {
                // Fallback for malformed requests (missing scheme/authority)
                // Just try to build a path-only URI
                new_path_str.parse::<http::Uri>().ok()
            };

            if let Some(final_uri) = new_uri {
                *req.uri_mut() = final_uri;
            } else {
                eprintln!("failed to construct valid URI for path: {}", path);
            }
        }

        let fut = self.inner.call(req);
        Box::pin(fut)
    }
}

// Add this implementation to satisfy the compiler error
impl<S: NamedService> NamedService for PathRewriterService<S> {
    const NAME: &'static str = S::NAME;
}

#[derive(Clone, Debug)]
pub struct PathRewriterLayer;

impl<S> tower::Layer<S> for PathRewriterLayer
where
    S: tower::Service<
            http::Request<tonic::body::Body>,
            Response = http::Response<tonic::body::Body>,
            Error = Infallible,
        > + Clone
        + Send
        + 'static,
    S::Future: Send + 'static,
{
    type Service = PathRewriterService<S>;

    fn layer(&self, inner: S) -> Self::Service {
        PathRewriterService { inner }
    }
}

static START_TIME: LazyLock<Instant> = LazyLock::new(Instant::now);

const APPEND_BATCH_MAX_EVENTS: usize = 2048;
const READ_RESPONSE_BATCH_SIZE_DEFAULT: u32 = 1024;
const READ_RESPONSE_BATCH_SIZE_MAX: u32 = 4096;

pub fn server_uptime() -> Duration {
    START_TIME.elapsed()
}

fn build_server_builder_with_options(tls: Option<ServerTlsOptions>) -> Server {
    let connection_window_bytes = connection_window_bytes();
    let stream_window_bytes = div_2_ceil_u32(connection_window_bytes);
    let mut server_builder = Server::builder()
        .http2_keepalive_interval(Some(Duration::from_secs(5)))
        .http2_keepalive_timeout(Some(Duration::from_secs(10)))
        .initial_stream_window_size(Some(stream_window_bytes))
        .initial_connection_window_size(Some(connection_window_bytes))
        .tcp_nodelay(true)
        .concurrency_limit_per_connection(1024);

    if let Some(opts) = tls {
        let identity = Identity::from_pem(opts.cert_pem, opts.key_pem);
        server_builder = server_builder
            .tls_config(ServerTlsConfig::new().identity(identity))
            .expect("failed to apply TLS config");
    }

    server_builder
}

/// Raise the process's open-file limit (`RLIMIT_NOFILE`) soft cap toward the hard
/// cap, once per process.
///
/// Each client connection is a socket = one file descriptor. With the common
/// default soft limit of 1024, ~1024 concurrent clients exhaust the descriptor
/// table (after stdio, the listener, the DB file, epoll, etc.), which surfaces as
/// connection/stream failures across every workload at ~1024 clients while lower
/// concurrencies are fine. Raising the soft limit to the hard limit removes that
/// wall without requiring operators to remember `ulimit -n`.
pub fn raise_open_file_limit() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(raise_open_file_limit_inner);
}

#[cfg(unix)]
fn raise_open_file_limit_inner() {
    // SAFETY: get/setrlimit are simple syscalls; we pass a valid, fully-initialized
    // `rlimit` and only read the returned values.
    unsafe {
        let mut lim = libc::rlimit {
            rlim_cur: 0,
            rlim_max: 0,
        };
        if libc::getrlimit(libc::RLIMIT_NOFILE, &mut lim) != 0 {
            eprintln!(
                "UmaDB: could not read open-file limit: {}",
                std::io::Error::last_os_error()
            );
            return;
        }
        let previous = lim.rlim_cur;
        if lim.rlim_max != libc::RLIM_INFINITY && previous >= lim.rlim_max {
            // println!(
            //     "UmaDB open-file limit: soft {previous} already at hard limit {}",
            //     lim.rlim_max
            // );
            return;
        }
        // Prefer the hard limit. When the hard limit is "unlimited" (common on
        // macOS) some kernels reject an unlimited soft value, so try large concrete
        // targets and fall back if the kernel rejects them.
        let candidates: &[libc::rlim_t] = if lim.rlim_max == libc::RLIM_INFINITY {
            &[1_048_576, 65_536]
        } else {
            &[lim.rlim_max]
        };
        let mut attempted = false;
        for &target in candidates.iter() {
            if target <= previous {
                continue;
            }
            attempted = true;
            let new = libc::rlimit {
                rlim_cur: target,
                rlim_max: lim.rlim_max,
            };
            if libc::setrlimit(libc::RLIMIT_NOFILE, &new) == 0 {
                // println!("UmaDB raised open-file limit: soft {previous} -> {target}");
                return;
            }
        }
        if !attempted {
            // Soft limit is already at least as high as anything we'd set.
            // println!("UmaDB open-file limit: soft {previous} is already sufficient");
            return;
        }
        eprintln!(
            "UmaDB: could not raise open-file limit from soft {previous}: {}. \
             Consider raising it manually (e.g. `ulimit -n 262144`).",
            std::io::Error::last_os_error()
        );
    }
}

#[cfg(not(unix))]
fn raise_open_file_limit_inner() {}

pub async fn start_server_with_options(
    options: ServerOptions,
    shutdown_rx: oneshot::Receiver<()>,
    ready_tx: Option<oneshot::Sender<std::net::SocketAddr>>,
) -> Result<(), Box<dyn std::error::Error>> {
    // Ensure we can accept many concurrent client connections (one fd each).
    let _ = server_uptime();
    raise_open_file_limit();

    let listen_addr = options.listen_addr;
    let addr = listen_addr.parse()?;
    // ---- Bind incoming manually like tonic ----
    let incoming = match TcpIncoming::bind(addr) {
        Ok(incoming) => incoming,
        Err(err) => {
            return Err(Box::new(DcbError::InitializationError(format!(
                "failed to bind to address {}: {}",
                addr, err
            ))));
        }
    }
    .with_nodelay(Some(true))
    .with_keepalive(Some(Duration::from_secs(60)));

    let local_addr = incoming.local_addr()?;

    if let Some(tx) = ready_tx {
        let _ = tx.send(local_addr);
    }

    // Create a shutdown broadcast channel for terminating ongoing subscriptions
    let (srv_shutdown_tx, srv_shutdown_rx) = watch::channel(false);

    // Construct the actual gRPC server implementation.
    let max_message_bytes = max_message_bytes();
    let stream_response_channel_depth = stream_response_channel_depth();

    let dcb_server =
        match UmaDbServer::new(srv_shutdown_rx, options.api_key.clone(), options.storage, max_message_bytes, stream_response_channel_depth) {
            Ok(server) => server,
            Err(err) => {
                return Err(Box::new(err));
            }
        };

    println!(
        "UmaDB has {:?} events",
        dcb_server
            .request_handler
            .head()
            .unwrap_or(Some(0))
            .unwrap_or(0)
    );
    let tls_mode_display_str = if options.tls.is_some() {
        "with TLS"
    } else {
        "without TLS"
    };

    let api_key_display_str = if options.api_key.is_some() {
        "with API key"
    } else {
        "without API key"
    };

    // gRPC Health service setup
    use tonic_health::ServingStatus; // server API expects this enum
    let (health_reporter, health_service) = tonic_health::server::health_reporter();
    // Set overall and service-specific health to SERVING
    health_reporter
        .set_service_status("", ServingStatus::Serving)
        .await;
    health_reporter
        .set_service_status("umadb.v1.DCB", ServingStatus::Serving)
        .await;
    let mut health_reporter_for_shutdown = health_reporter.clone();

    // Apply PathRewriterLayer at the server level to intercept all requests before routing
    let mut builder = build_server_builder_with_options(options.tls)
        .layer(PathRewriterLayer)
        .add_service(health_service);

    // Add DCB service (auth enforced inside RPC handlers if configured)
    let grpc_dcb_server = {
        let grpc_dcb_server = dcb_server
            .into_service();
        if let Some(max_message_bytes) = max_message_bytes {
            grpc_dcb_server
                .max_decoding_message_size(max_message_bytes)
                .max_encoding_message_size(mul_1_2_nearest_usize(max_message_bytes))
        } else {
            grpc_dcb_server
        }
    };
    builder = builder.add_service(grpc_dcb_server);
    let router = builder;

    println!("UmaDB is listening on {local_addr} ({tls_mode_display_str}, {api_key_display_str})");
    println!("UmaDB started in {:?}", server_uptime());
    // let incoming = router.server.bind_incoming();

    let shutdown_grace = Duration::from_secs(2);
    let shutdown_started = Arc::new(Notify::new());
    let shutdown_started_for_signal = shutdown_started.clone();

    let mut serve_fut: Pin<Box<dyn Future<Output = Result<(), tonic::transport::Error>> + Send>> =
        Box::pin(router.serve_with_incoming_shutdown(incoming, async move {
            // Wait for an external shutdown trigger
            let _ = shutdown_rx.await;
            // Mark health as NOT_SERVING, then clear the service statuses.
            // Clearing drops the watch channel senders, which ends any active
            // health watch streams so the server can exit promptly.
            health_reporter_for_shutdown
                .set_service_status("", ServingStatus::NotServing)
                .await;
            health_reporter_for_shutdown
                .set_service_status("umadb.v1.DCB", ServingStatus::NotServing)
                .await;
            health_reporter_for_shutdown.clear_service_status("").await;
            health_reporter_for_shutdown
                .clear_service_status("umadb.v1.DCB")
                .await;
            // Broadcast shutdown to all subscription tasks
            let _ = srv_shutdown_tx.send(true);
            // Signal that graceful shutdown has begun so the grace timer starts now.
            shutdown_started_for_signal.notify_one();
        }));

    tokio::select! {
        res = &mut serve_fut => {
            res?;
        }
        _ = async {
            shutdown_started.notified().await;
            tokio::time::sleep(shutdown_grace).await;
        } => {
            // Grace period expired while hyper/h2 was still waiting on a stream/connection;
            // drop `serve_fut` and proceed to exit cleanly rather than hanging until SIGKILL.
            drop(serve_fut);
        }
    }
    println!("\nUmaDB server shutdown complete");

    Ok(())
}

/// Maximum number of blocking batch read allowed to execute
/// concurrently on the blocking thread pool.
///
/// This bounds CPU oversubscription so that the (small, fixed) Tokio reactor
/// threads always have CPU to service HTTP/2 keepalive frames. Permits are
/// acquired per batch and released between batches, so this does NOT limit the
/// number of live (mostly-parked) reads or subscriptions — only how many are
/// actively scanning storage at any instant.
///
/// Defaults to `available_parallelism() * PER_CORE`; overridable via the
/// `UMADB_READER_THREADS` environment variable.
fn readers_concurrency_limit() -> usize {
    const PER_CORE: usize = 4;
    if let Some(n) = std::env::var("UMADB_READER_THREADS")
        .ok()
        .and_then(|s| s.parse::<usize>().ok())
        .filter(|n| *n > 0)
    {
        return n;
    }
    std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(4)
        .saturating_mul(PER_CORE)
        .max(PER_CORE)
}

pub const SERVER_VERSION: &str = env!("CARGO_PKG_VERSION");
const DEFAULT_MAX_MESSAGE_BYTES: usize = 3_670_016; // 3.5 MiB
const PER_EVENT_FRAMING_OVERHEAD: usize = 11;

// gRPC server implementation
pub struct UmaDbServer {
    pub(crate) request_handler: UmaDbServerRequestHandler,
    shutdown_watch_rx: watch::Receiver<bool>,
    api_key: Option<String>,
    // Limits concurrent blocking read/subscribe batch-scans (see `read_scan_concurrency_limit`).
    readers_semaphore: Arc<Semaphore>,
    max_message_bytes: Option<usize>,
    stream_response_channel_depth: usize,
}

impl UmaDbServer {
    pub fn new(
        shutdown_watch_rx: watch::Receiver<bool>,
        api_key: Option<String>,
        storage_options: StorageOptions,
        max_message_bytes: Option<usize>,
        stream_response_channel_depth: usize,
    ) -> DcbResult<Self> {
        let request_handler = UmaDbServerRequestHandler::new(storage_options)?;
        let readers_semaphore = Arc::new(Semaphore::new(readers_concurrency_limit()));
        Ok(Self {
            request_handler,
            shutdown_watch_rx,
            api_key,
            readers_semaphore,
            max_message_bytes,
            stream_response_channel_depth,
        })
    }

    pub fn into_service(self) -> umadb_proto::v1::dcb_server::DcbServer<Self> {
        umadb_proto::v1::dcb_server::DcbServer::new(self)
    }

    fn enforce_api_key(&self, metadata: &tonic::metadata::MetadataMap) -> Result<(), Status> {
        if let Some(expected) = &self.api_key {
            let auth = metadata.get("authorization");
            let expected_val = format!("Bearer {}", expected);
            let ok = auth
                .and_then(|m| m.to_str().ok())
                .map(|s| s == expected_val)
                .unwrap_or(false);
            if !ok {
                return Err(status_from_dcb_error(DcbError::AuthenticationError(
                    "missing or invalid API key".to_string(),
                )));
            }
        }
        Ok(())
    }
}

#[tonic::async_trait]
impl umadb_proto::v1::dcb_server::Dcb for UmaDbServer {
    type ReadStream =
        Pin<Box<dyn Stream<Item = Result<umadb_proto::v1::ReadResponse, Status>> + Send + 'static>>;
    async fn read(
        &self,
        request: Request<umadb_proto::v1::ReadRequest>,
    ) -> Result<Response<Self::ReadStream>, Status> {
        let max_message_bytes = self.max_message_bytes.unwrap_or(DEFAULT_MAX_MESSAGE_BYTES);

        // Enforce API key if configured
        self.enforce_api_key(request.metadata())?;
        let read_request = request.into_inner();

        // Avoid confusion by reporting the usage error with guidance.
        #[allow(deprecated)]
        if read_request.subscribe.unwrap_or(false) {
            return Err(status_from_dcb_error(DcbError::InvalidArgument(
                "The `subscribe` argument of `read()` has been deprecated. \
                Please call the `subscribe()` method instead."
                    .to_string(),
            )));
        }

        // Convert protobuf query to DCB types
        let query: Option<DcbQuery> = read_request.query.map(|q| q.into());
        let backwards = read_request.backwards.unwrap_or(false);
        let start = match (read_request.start, read_request.after) {
            (Some(_), Some(_)) => {
                return Err(status_from_dcb_error(DcbError::InvalidArgument(
                    "cannot specify both 'start' and 'after'".to_string(),
                )));
            }
            (Some(start), None) => Some(start),
            (None, Some(after)) => {
                if !backwards {
                    // TODO: Maybe, if after is u64::MAX, decide there are no matching events without reading.
                    Some(after.saturating_add(1))
                } else {
                    Some(after.saturating_sub(1))
                }
            }
            (None, None) => None,
        };
        let limit = read_request.limit;
        // Cap requested batch size.
        let batch_size = read_request
            .batch_size
            .unwrap_or(READ_RESPONSE_BATCH_SIZE_DEFAULT)
            .clamp(1, READ_RESPONSE_BATCH_SIZE_MAX);

        // Create a channel for streaming responses (deeper buffer to reduce backpressure under concurrency)
        let (tx, rx) = mpsc::channel(self.stream_response_channel_depth);
        // Clone the request handler.
        let request_handler = self.request_handler.clone();
        // Clone the shutdown watch receiver.
        let mut shutdown_watch_rx = self.shutdown_watch_rx.clone();
        let shutdown_error_status = status_from_dcb_error(DcbError::CancelledByServer(
            "server shutting down".to_string(),
        ));

        let cancel_signal = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let cancel_signal_for_task = cancel_signal.clone();
        let shutdown_signal = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let shutdown_signal_for_task = shutdown_signal.clone();
        let read_scan_semaphore = self.readers_semaphore.clone();

        // Spawn a task to handle the read operation and stream multiple batches
        tokio::spawn(async move {
            // Ensure we can reuse the same query across batches
            let query_clone = query;
            let mut next_start = start;
            let mut sent_any = false;
            let mut remaining_limit = limit.unwrap_or(u32::MAX);
            let mut captured_db_head: Option<u64> = None;
            let mut have_captured_db_head: bool = false;
            loop {
                // TODO: Can remove this check when we sure that cancel_signal_for_task
                //  is fully respected by all paths in spawn_blocking(handler.read).
                // Exit if the client has gone away or the server is shutting down.
                if tx.is_closed() {
                    cancel_signal_for_task.store(true, std::sync::atomic::Ordering::SeqCst);
                    break;
                }
                if *shutdown_watch_rx.borrow() {
                    shutdown_signal_for_task.store(true, std::sync::atomic::Ordering::SeqCst);
                    // println!("{:?}: Sending shutdown error", server_uptime());
                    let _ = tx.try_send(Err(shutdown_error_status));
                    break;
                }
                // Determine per-iteration limit.
                let read_limit = remaining_limit.min(batch_size);
                // If subscription and remaining exhausted (limit reached), terminate
                if limit.is_some() && remaining_limit == 0 {
                    break;
                }
                // Throttle concurrent blocking scans so reactor threads stay free to
                // service HTTP/2 keepalive. The permit is held only for this batch scan
                // (moved into the closure), and released before we send the batch below.
                let permit = match read_scan_semaphore.clone().acquire_owned().await {
                    Ok(permit) => permit,
                    Err(_) => break,
                };
                let handler = request_handler.clone();
                let query_val = query_clone.clone();
                let limit_val = Some(read_limit);
                let cancel_for_blocking = cancel_signal_for_task.clone();
                let shutdown_for_blocking = shutdown_signal_for_task.clone();
                let mut blocking_handle = tokio::task::spawn_blocking(move || {
                    let _permit = permit;
                    handler.read(
                        query_val,
                        backwards,
                        next_start,
                        limit_val,
                        Some(cancel_for_blocking),
                        Some(shutdown_for_blocking),
                    )
                });

                let res = tokio::select! {
                    res = &mut blocking_handle => {
                        res.map_err(|e| DcbError::InternalError(e.to_string())).and_then(|res| res)
                    }
                    _ = tx.closed() => {
                        cancel_signal_for_task.store(true, std::sync::atomic::Ordering::SeqCst);
                        // Await the task to ensure it finishes and doesn't leak
                        let _ = blocking_handle.abort();
                        let _ = blocking_handle.await;
                        break;
                    }
                    _ = shutdown_watch_rx.changed() => {
                        shutdown_signal_for_task.store(true, std::sync::atomic::Ordering::SeqCst);
                        let _ = blocking_handle.abort();
                        let _ = blocking_handle.await;
                        // println!("{:?}: Sending shutdown error", server_uptime());
                        let _ = tx.try_send(Err(shutdown_error_status));
                        break;
                    }
                };

                match res {
                    Ok((dcb_sequenced_events, db_head)) => {
                        // Capture the db head from the first read.
                        if !have_captured_db_head {
                            captured_db_head = db_head;
                            have_captured_db_head = true;
                        }

                        // Capture the original length before consuming events
                        let original_len = dcb_sequenced_events.len();
                        let read_less_than_read_limit = (original_len as u32) < read_limit;

                        // Map events to protobuf messages, discarding if position too large.
                        let sequenced_event_protos: Vec<umadb_proto::v1::SequencedEvent> =
                            dcb_sequenced_events
                                .into_iter()
                                .filter(|e| {
                                    if let Some(h) = captured_db_head {
                                        e.position <= h
                                    } else {
                                        true
                                    }
                                })
                                .map(umadb_proto::v1::SequencedEvent::from)
                                .collect();

                        // Check if we filtered out any events
                        let reached_captured_head = captured_db_head.is_some()
                            && sequenced_event_protos.len() < original_len;

                        if sequenced_event_protos.is_empty() {
                            if !sent_any {
                                // At least send an empty response to communicate head.
                                // println!("{:?}: Sending empty response", server_uptime());
                                let response = umadb_proto::v1::ReadResponse {
                                    events: vec![],
                                    head: UmaDb::calc_read_response_head(start, backwards, limit, captured_db_head, None)
                                };
                                let _ = tx.send(Ok(response)).await;
                            }
                            // Stop looping, because there's nothing else to read.
                            break;
                        }

                        // Capture values needed after sequenced_event_protos is moved.
                        let sent_count = sequenced_event_protos.len() as u32;

                        let last_event_position = sequenced_event_protos.last().map(|e| e.position);

                        // Split the events into chunks that each fit within the gRPC message
                        // size limit. The default gRPC max message size is 4 MiB; we use a
                        // slightly smaller limit (3.5 MiB) to leave room for framing overhead.
                        // For each SequencedEvent embedded in a `repeated` field, the wire
                        // cost is: 1 byte tag + varint(len) + len. We conservatively add 11
                        // bytes per event to account for the tag and the largest possible
                        // length-prefix varint (10 bytes), which is more than enough in
                        // practice.
                        //
                        // The `head` field is only meaningful on the final chunk; intermediate
                        // chunks carry `head: None` so clients don't misinterpret a mid-batch
                        // position as the stream head.

                        let mut chunk_start = 0usize;
                        let mut chunk_bytes = 0usize;
                        let mut send_failed = false;

                        for (i, event) in sequenced_event_protos.iter().enumerate() {
                            let event_size = event.encoded_len() + PER_EVENT_FRAMING_OVERHEAD;
                            // If adding this event would exceed the limit (and the chunk is
                            // non-empty), flush the current chunk first.
                            if chunk_bytes + event_size > max_message_bytes && i > chunk_start {
                                let chunk = sequenced_event_protos[chunk_start..i].to_vec();
                                // println!("{:?}: Sending response with {} events", server_uptime(), chunk.len());
                                let response = umadb_proto::v1::ReadResponse {
                                    events: chunk,
                                    head: None,
                                };
                                if tx.send(Ok(response)).await.is_err() {
                                    send_failed = true;
                                    break;
                                }
                                sent_any = true;
                                chunk_start = i;
                                chunk_bytes = 0;
                            }
                            chunk_bytes += event_size;
                        }

                        // Send any remaining events as the final chunk, carrying the real head.
                        if !send_failed && chunk_start < sequenced_event_protos.len() {
                            let chunk = sequenced_event_protos[chunk_start..].to_vec();
                            // println!("{:?}: Sending response with {} events", server_uptime(), chunk.len());
                            let response = umadb_proto::v1::ReadResponse {
                                events: chunk,
                                head: UmaDb::calc_read_response_head(start, backwards, limit, captured_db_head, last_event_position)
                            };
                            if tx.send(Ok(response)).await.is_err() {
                                send_failed = true;
                            } else {
                                sent_any = true;
                            }
                        }

                        if send_failed {
                            break;
                        }

                        // Advance the cursor (use a new reader on the next loop iteration)
                        next_start = last_event_position.map(|p| {
                            if backwards {
                                p.saturating_sub(1)
                            } else {
                                p.saturating_add(1)
                            }
                        });

                        // Stop streaming further if we read less than limit or
                        // reached the captured head boundary.
                        if read_less_than_read_limit || reached_captured_head {
                            break;
                        }

                        // Decrease the remaining overall limit if any, and stop if reached
                        if limit.is_some() {
                            remaining_limit = remaining_limit.saturating_sub(sent_count);
                            if remaining_limit == 0 {
                                break;
                            }
                        }

                        // Yield to let other tasks progress under high concurrency
                        tokio::task::yield_now().await;
                    }
                    Err(e) => {
                        if matches!(e, DcbError::CancelledByUser()) {
                            // Silently stop if canceled by user, since
                            // the client has already given up, and the
                            // client already knows it has canceled, so
                            // this simply avoids sending an error that
                            // will go nowhere anyway.
                        } else {
                            let _ = tx.send(Err(status_from_dcb_error(e))).await;
                        }
                        break;
                    }
                }
            }
        });

        // Return the receiver as a stream
        Ok(Response::new(
            Box::pin(ReceiverStream::new(rx)) as Self::ReadStream
        ))
    }

    type SubscribeStream = Pin<
        Box<dyn Stream<Item = Result<umadb_proto::v1::SubscribeResponse, Status>> + Send + 'static>,
    >;

    async fn subscribe(
        &self,
        request: Request<umadb_proto::v1::SubscribeRequest>,
    ) -> Result<Response<Self::SubscribeStream>, Status> {
        let max_message_bytes = self.max_message_bytes.unwrap_or(DEFAULT_MAX_MESSAGE_BYTES);

        // Enforce API key if configured
        self.enforce_api_key(request.metadata())?;
        let subscribe_request = request.into_inner();

        // Convert protobuf query to DCB types
        let query: Option<DcbQuery> = subscribe_request.query.map(|q| q.into());
        let after = subscribe_request.after;

        // Immediately return empty stream if after is u64::MAX.
        if let Some(u64::MAX) = after {
            let (_, rx) = mpsc::channel(1); // Dummy channel that immediately closes
            return Ok(Response::new(
                Box::pin(ReceiverStream::new(rx)) as Self::SubscribeStream
            ));
        }

        // Cap requested batch size.
        let batch_size = subscribe_request
            .batch_size
            .unwrap_or(READ_RESPONSE_BATCH_SIZE_DEFAULT)
            .clamp(1, READ_RESPONSE_BATCH_SIZE_MAX);

        // Create a channel for streaming responses
        let (tx, rx) = mpsc::channel(self.stream_response_channel_depth);
        // Clone the request handler.
        let request_handler = self.request_handler.clone();
        // Clone the shutdown watch receiver.
        let mut shutdown_watch_rx = self.shutdown_watch_rx.clone();

        let cancel_signal = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let cancel_signal_for_task = cancel_signal.clone();
        let shutdown_signal = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let shutdown_signal_for_task = shutdown_signal.clone();
        let shutdown_error_status = status_from_dcb_error(DcbError::CancelledByServer(
            "server shutting down".to_string(),
        ));
        let read_scan_semaphore = self.readers_semaphore.clone();

        // Wrap query in an Arc so we don't deep-clone Strings/Vecs on every batch loop
        let query_arc = query.map(Arc::new);

        // Spawn a task to handle the subscribe operation and stream multiple batches
        tokio::spawn(async move {
            // Ensure we can reuse the same query across batches
            let query_arc = query_arc;

            let mut next_read_start = after.map(|a| a.saturating_add(1));
            // Create a watch receiver for head updates
            let mut head_rx = request_handler.watch_head();

            loop {
                // TODO: Can remove this check when we sure that cancel_signal_for_task
                //  is fully respected by all paths in spawn_blocking(handler.read).
                // Exit if the client has gone away or the server is shutting down.
                if tx.is_closed() {
                    cancel_signal_for_task.store(true, std::sync::atomic::Ordering::SeqCst);
                    break;
                }
                if *shutdown_watch_rx.borrow() {
                    shutdown_signal_for_task.store(true, std::sync::atomic::Ordering::SeqCst);
                    let _ = tx.try_send(Err(shutdown_error_status));
                    break;
                }
                // Prepare to read.
                let handler = request_handler.clone();
                let query_val = query_arc.clone();
                let batch_size_val = Some(batch_size);
                let cancel_for_blocking = cancel_signal_for_task.clone();
                let shutdown_for_blocking = shutdown_signal_for_task.clone();

                // Throttle concurrent blocking scans so reactor threads stay free to
                // service HTTP/2 keepalive. The permit is held only for this batch scan
                // (moved into the closure), and released before we send the batch or wait
                // for new events below — so long-lived subscriptions do not tie up a permit.
                let permit = match read_scan_semaphore.clone().acquire_owned().await {
                    Ok(permit) => permit,
                    Err(_) => break,
                };

                // Clear any pending watch notifications BEFORE we take our database snapshot.
                // This acknowledges any writes that happened during our previous loop iterations.
                // Because we are about to take a fresh snapshot, we will naturally see those
                // writes anyway. If we don't clear them now, those old notifications will cause
                // a wasted, phantom loop iteration when we eventually hit `head_rx.changed().await`.
                let _ = head_rx.borrow_and_update();

                // Spawn a blocking task for reading.
                let mut blocking_handle = tokio::task::spawn_blocking(move || {
                    let _permit = permit;
                    handler.read(
                        // TODO: Change to pass Arc down the stack.
                        query_val.as_deref().cloned(),
                        false,
                        next_read_start,
                        batch_size_val,
                        Some(cancel_for_blocking),
                        Some(shutdown_for_blocking),
                    )
                });

                // Wait until the read completed, or we got closed or shutdown.
                let res = tokio::select! {
                    res = &mut blocking_handle => {
                        res.map_err(|e| DcbError::InternalError(e.to_string())).and_then(|res| res)
                    }
                    _ = tx.closed() => {
                        cancel_signal_for_task.store(true, std::sync::atomic::Ordering::SeqCst);
                        let _ = blocking_handle.abort();
                        let _ = blocking_handle.await;
                        break;
                    }
                    _ = shutdown_watch_rx.changed() => {
                        shutdown_signal_for_task.store(true, std::sync::atomic::Ordering::SeqCst);
                        let _ = tx.try_send(Err(shutdown_error_status));
                        let _ = blocking_handle.abort();
                        let _ = blocking_handle.await;
                        break;
                    }
                };

                match res {
                    Ok((dcb_sequenced_events, _unused_db_head)) => {
                        // Map events to protobuf type
                        let sequenced_event_protos: Vec<umadb_proto::v1::SequencedEvent> =
                            dcb_sequenced_events
                                .into_iter()
                                .map(umadb_proto::v1::SequencedEvent::from)
                                .collect();

                        if sequenced_event_protos.is_empty() {
                            // For subscriptions, wait for new events instead of terminating
                            tokio::select! {
                                _ = head_rx.changed() => {},
                                _ = shutdown_watch_rx.changed() => {
                                    let _ = tx.try_send(Err(shutdown_error_status));
                                    break;
                                },
                                _ = tx.closed() => {
                                    break;
                                },
                            }
                            continue;
                        }

                        let count = sequenced_event_protos.len();
                        let last_seen_position = sequenced_event_protos.last().map(|e| e.position);

                        // Split the events into chunks that each fit within the gRPC message
                        // size limit. The default gRPC max message size is 4 MiB; we use a
                        // slightly smaller limit (3.5 MiB) to leave room for framing overhead.
                        // For each SequencedEvent embedded in a `repeated` field, the wire
                        // cost is: 1 byte tag + varint(len) + len. We conservatively add 11
                        // bytes per event to account for the tag and the largest possible
                        // length-prefix varint (10 bytes), which is more than enough in
                        // practice.

                        let mut chunk_start = 0usize;
                        let mut chunk_bytes = 0usize;
                        let mut send_failed = false;

                        for (i, event) in sequenced_event_protos.iter().enumerate() {
                            let event_size = event.encoded_len() + PER_EVENT_FRAMING_OVERHEAD;
                            // If adding this event would exceed the limit (and the chunk is
                            // non-empty), flush the current chunk first.
                            if chunk_bytes + event_size > max_message_bytes && i > chunk_start {
                                let chunk = sequenced_event_protos[chunk_start..i].to_vec();
                                let response = umadb_proto::v1::SubscribeResponse { events: chunk };
                                if tx.send(Ok(response)).await.is_err() {
                                    send_failed = true;
                                    break;
                                }
                                chunk_start = i;
                                chunk_bytes = 0;
                            }
                            chunk_bytes += event_size;
                        }

                        // Send any remaining events that didn't fill a full chunk.
                        if !send_failed && chunk_start < sequenced_event_protos.len() {
                            let chunk = sequenced_event_protos[chunk_start..].to_vec();
                            let response = umadb_proto::v1::SubscribeResponse { events: chunk };
                            if tx.send(Ok(response)).await.is_err() {
                                send_failed = true;
                            }
                        }

                        if send_failed {
                            break;
                        }

                        if let Some(position) = last_seen_position {
                            // End the subscription if last_seen_position is Some(u64:MAX).
                            if position == u64::MAX {
                                break;
                            }
                            // Next read starts after the last seen position.
                            next_read_start = Some(position.saturating_add(1));
                        }

                        // FEATURE: Dynamic Linger (Smart Batching)
                        // If the batch we just sent wasn't full, we have caught up to the DB head.
                        // Instead of instantly looping and starving writers for CPU time on tiny
                        // 1-event reads, we pause for 2ms. This allows concurrent writers to queue
                        // up a massive batch. Because we ALREADY sent the data to the client,
                        // this does not penalize latency for idle/low-load systems!
                        if count < batch_size as usize {
                            tokio::time::sleep(Duration::from_millis(2)).await;
                        } else {
                            tokio::task::yield_now().await;
                        }
                    }
                    Err(e) => {
                        if matches!(e, DcbError::CancelledByUser()) {
                            // Silently stop if canceled by user, since
                            // the client has already given up, and the
                            // client already knows it has canceled, so
                            // this simply avoids sending an error that
                            // will go nowhere anyway.
                        } else {
                            let _ = tx.send(Err(status_from_dcb_error(e))).await;
                        }
                        break;
                    }
                }
            }
        });

        // Return the receiver as a stream
        Ok(Response::new(
            Box::pin(ReceiverStream::new(rx)) as Self::SubscribeStream
        ))
    }

    async fn append(
        &self,
        request: Request<umadb_proto::v1::AppendRequest>,
    ) -> Result<Response<umadb_proto::v1::AppendResponse>, Status> {
        // Enforce API key if configured
        self.enforce_api_key(request.metadata())?;
        let req = request.into_inner();

        // Convert protobuf types to API types
        let events: Vec<DcbEvent> = match req.events.into_iter().map(|e| e.try_into()).collect() {
            Ok(events) => events,
            Err(e) => {
                return Err(status_from_dcb_error(e));
            }
        };
        let condition = req.condition.map(|c| c.into());

        let cancel_signal = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let cancel_signal_for_task = cancel_signal.clone();

        // Create a way to watch for the request being cancelled/dropped
        let (cancel_tx, cancel_rx) = oneshot::channel();
        let _guard = CancellationGuard(Some(cancel_tx));

        // Spawn a monitoring task that survives the gRPC future being dropped
        let cancel_signal_for_monitoring = cancel_signal.clone();
        tokio::spawn(async move {
            // This resolves when _guard is dropped (client disconnects)
            // or when the gRPC method finishes normally.
            let _ = cancel_rx.await;
            cancel_signal_for_monitoring.store(true, std::sync::atomic::Ordering::SeqCst);
        });

        // Call the event store append method
        let res = self
            .request_handler
            .append(
                events,
                condition,
                req.tracking_info.map(|t| TrackingInfo {
                    source: t.source,
                    position: t.position,
                }),
                Some(cancel_signal_for_task.clone()),
                None,
            )
            .await;

        match res {
            Ok(position) => Ok(Response::new(umadb_proto::v1::AppendResponse { position })),
            Err(e) => Err(status_from_dcb_error(e)),
        }
    }

    async fn head(
        &self,
        request: Request<umadb_proto::v1::HeadRequest>,
    ) -> Result<Response<umadb_proto::v1::HeadResponse>, Status> {
        // Enforce API key if configured
        self.enforce_api_key(request.metadata())?;
        // `head()` reads a single header page (O(1)), but it is still blocking storage
        // I/O and must not run on a reactor thread, or it steals time from HTTP/2
        // keepalive under high concurrency. It is cheap enough not to need a permit.
        let request_handler = self.request_handler.clone();
        let res = tokio::task::spawn_blocking(move || request_handler.head())
            .await
            .map_err(|e| status_from_dcb_error(DcbError::InternalError(e.to_string())))?;
        match res {
            Ok(position) => {
                // Return the position as a response
                Ok(Response::new(umadb_proto::v1::HeadResponse { position }))
            }
            Err(e) => Err(status_from_dcb_error(e)),
        }
    }

    async fn get_tracking_info(
        &self,
        request: Request<umadb_proto::v1::TrackingRequest>,
    ) -> Result<Response<umadb_proto::v1::TrackingResponse>, Status> {
        // Enforce API key if configured
        self.enforce_api_key(request.metadata())?;
        let req = request.into_inner();
        // This does a tracking-tree descent (bounded, but real file I/O), so run it off
        // the reactor and gate it with the same semaphore as read scans to bound
        // concurrent blocking storage work. The permit is released as soon as it returns.
        let permit = match self.readers_semaphore.clone().acquire_owned().await {
            Ok(permit) => permit,
            Err(_) => {
                return Err(status_from_dcb_error(DcbError::InternalError(
                    "read-scan semaphore closed".to_string(),
                )));
            }
        };
        let request_handler = self.request_handler.clone();
        let res = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            request_handler.get_tracking_info(req.source)
        })
        .await
        .map_err(|e| status_from_dcb_error(DcbError::InternalError(e.to_string())))?;
        match res {
            Ok(position) => Ok(Response::new(umadb_proto::v1::TrackingResponse {
                position,
            })),
            Err(e) => Err(status_from_dcb_error(e)),
        }
    }

    async fn get_server_info(
        &self,
        request: Request<umadb_proto::v1::ServerInfoRequest>,
    ) -> Result<Response<umadb_proto::v1::ServerInfoResponse>, Status> {
        self.enforce_api_key(request.metadata())?;
        Ok(Response::new(umadb_proto::v1::ServerInfoResponse {
            version: SERVER_VERSION.to_string(),
            protocol_version: PROTOCOL_VERSION,
        }))
    }
}

// Function to start the gRPC server with a shutdown signal
// - this is only used in tests and benchmarks
#[cfg(any(test, feature = "test-utils"))]
pub async fn start_server<P: AsRef<std::path::Path>>(
    db_path: P,
    addr: &str,
    shutdown_rx: oneshot::Receiver<()>,
    ready_tx: Option<oneshot::Sender<std::net::SocketAddr>>,
) -> Result<(), Box<dyn std::error::Error>> {
    let pipelined_writer = std::env::var("UMADB_PIPELINED_WRITER")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(false);

    let page_cache_max_mb = std::env::var("UMADB_PAGE_CACHE_MAX_MB")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);

    let options = ServerOptions {
        listen_addr: addr.to_string(),
        tls: None,
        api_key: None,
        storage: StorageOptions::default()
            .db_path(db_path.as_ref())
            .pipelined_writer(pipelined_writer)
            .page_cache_max_mb(page_cache_max_mb),
    };
    start_server_with_options(options, shutdown_rx, ready_tx).await
}
