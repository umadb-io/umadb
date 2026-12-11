use crate::errors::invalid_arg;
use clap::Parser;
use napi::bindgen_prelude::*;
use napi_derive::napi;
use tokio::sync::{oneshot, Mutex};
use tokio::task::JoinHandle;
use umadb_server::{
    raise_open_file_limit, start_server_with_options, ReadMethod, ServerOptions, ServerTlsOptions,
    StorageOptions,
};

#[napi(object)]
pub struct JsServerConfig {
    pub db_path: String,
    pub listen: Option<String>,
    pub tls_cert: Option<String>,
    pub tls_key: Option<String>,
    pub api_key: Option<String>,
    pub read_method: Option<String>,
    pub page_cache_max_pages: Option<u32>,
    pub page_cache_max_mb: Option<u32>,
    pub zero_fill_pages: Option<bool>,
    pub pipelined_writer: Option<bool>,
    pub max_blocking_threads: Option<u32>,
}

#[derive(Parser, Debug)]
#[command(version)]
struct CliArgs {
    /// Address to bind to
    #[arg(long = "listen", env = "UMADB_LISTEN", default_value = "127.0.0.1:50051")]
    listen: String,

    /// Path to database file or directory
    #[arg(long = "db-path", env = "UMADB_DB_PATH", default_value = "./uma.db")]
    db_path: String,

    /// Path to server TLS certificate (PEM), optional
    #[arg(long = "tls-cert", env = "UMADB_TLS_CERT", required = false)]
    tls_cert: Option<String>,

    /// Path to server TLS private key (PEM), optional
    #[arg(long = "tls-key", env = "UMADB_TLS_KEY", required = false)]
    tls_key: Option<String>,

    /// API key for authenticating clients, optional
    #[arg(long = "api-key", env = "UMADB_API_KEY", required = false)]
    api_key: Option<String>,

    /// Read method (fileio or mmap)
    #[arg(long = "read-method", env = "UMADB_READ_METHOD", default_value = "fileio")]
    read_method: String,

    /// Page cache max pages (0 to disable)
    #[arg(long = "page-cache-max-pages", env = "UMADB_PAGE_CACHE_MAX_PAGES", default_value = "0")]
    page_cache_max_pages: usize,

    /// Page cache max size in MB (0 to disable)
    #[arg(long = "page-cache-max-mb", env = "UMADB_PAGE_CACHE_MAX_MB", default_value = "0")]
    page_cache_max_mb: usize,

    /// Zero-fill pages
    #[arg(
        long = "zero-fill-pages",
        env = "UMADB_ZERO_FILL_PAGES",
        default_value = "true",
        action = clap::ArgAction::Set
    )]
    zero_fill_pages: bool,

    /// Pipelined writer
    #[arg(
        long = "pipelined-writer",
        env = "UMADB_PIPELINED_WRITER",
        default_value = "false",
        action = clap::ArgAction::Set
    )]
    pipelined_writer: bool,

    /// Maximum number of blocking threads
    #[arg(long = "max-blocking-threads", env = "UMADB_MAX_BLOCKING_THREADS", default_value = "512")]
    max_blocking_threads: usize,
}

fn parse_read_method(raw: &str) -> Result<ReadMethod> {
    raw.parse::<ReadMethod>()
        .map_err(|e| invalid_arg(format!("Invalid read method '{raw}': {e}")))
}

fn build_server_options(cfg: &JsServerConfig, listen_addr: &str) -> Result<ServerOptions> {
    let tls = ServerTlsOptions::from_path_strings(cfg.tls_cert.clone(), cfg.tls_key.clone())
        .map_err(|e| invalid_arg(e.to_string()))?;

    let read_method = match &cfg.read_method {
        Some(m) => parse_read_method(m)?,
        None => ReadMethod::FileIo,
    };

    let mut storage = StorageOptions::default()
        .db_path(&cfg.db_path)
        .read_method(read_method)
        .pipelined_writer(cfg.pipelined_writer.unwrap_or(false));

    if let Some(pages) = cfg.page_cache_max_pages {
        storage.page_cache_max_pages = pages as usize;
    }
    if let Some(mb) = cfg.page_cache_max_mb {
        storage.page_cache_max_mb = mb as usize;
    }
    if let Some(zero_fill) = cfg.zero_fill_pages {
        storage.zero_fill_pages = zero_fill;
    }

    Ok(ServerOptions {
        listen_addr: listen_addr.to_string(),
        tls,
        api_key: cfg.api_key.clone(),
        storage,
    })
}

#[napi]
pub fn parse_cli_args(args: Vec<String>) -> Result<JsServerConfig> {
    let mut cmd = <CliArgs as clap::CommandFactory>::command();
    cmd = cmd.about(format!(
        "UmaDB gRPC server ({}-{})",
        std::env::consts::OS,
        std::env::consts::ARCH
    ));
    let matches = cmd.get_matches_from(args);
    let parsed = match <CliArgs as clap::FromArgMatches>::from_arg_matches(&matches) {
        Ok(a) => a,
        Err(e) => {
            let _ = e.print();
            std::process::exit(e.exit_code());
        }
    };

    // Validate read method and TLS pair early so invalid flags fail fast
    let _ = parse_read_method(&parsed.read_method)?;
    let _ = ServerTlsOptions::from_path_strings(parsed.tls_cert.clone(), parsed.tls_key.clone())
        .map_err(|e| invalid_arg(e.to_string()))?;

    Ok(JsServerConfig {
        db_path: parsed.db_path,
        listen: Some(parsed.listen),
        tls_cert: parsed.tls_cert,
        tls_key: parsed.tls_key,
        api_key: parsed.api_key,
        read_method: Some(parsed.read_method),
        page_cache_max_pages: Some(parsed.page_cache_max_pages as u32),
        page_cache_max_mb: Some(parsed.page_cache_max_mb as u32),
        zero_fill_pages: Some(parsed.zero_fill_pages),
        pipelined_writer: Some(parsed.pipelined_writer),
        max_blocking_threads: Some(parsed.max_blocking_threads as u32),
    })
}

#[napi]
pub struct NativeEmbeddedServer {
    url: String,
    shutdown_tx: Mutex<Option<oneshot::Sender<()>>>,
    join_handle: Mutex<Option<JoinHandle<()>>>,
}

#[napi]
impl NativeEmbeddedServer {
    #[napi(factory)]
    pub async fn start(config: JsServerConfig) -> Result<Self> {
        raise_open_file_limit();

        let requested_listen = config
            .listen
            .clone()
            .unwrap_or_else(|| "127.0.0.1:0".to_string());
        let scheme = if config.tls_cert.is_some() {
            "https"
        } else {
            "http"
        };

        let server_opts = build_server_options(&config, &requested_listen)?;
        let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
        let (ready_tx, ready_rx) = oneshot::channel::<std::net::SocketAddr>();

        let handle = tokio::spawn(async move {
            if let Err(err) =
                start_server_with_options(server_opts, shutdown_rx, Some(ready_tx)).await
            {
                eprintln!("UmaDB embedded server exited with error: {err}");
            }
        });

        let bound_addr = ready_rx.await.map_err(|_| {
            napi::Error::new(
                Status::GenericFailure,
                "UmaDB server failed to start listening",
            )
        })?;
        let url = format!("{scheme}://{bound_addr}");

        Ok(Self {
            url,
            shutdown_tx: Mutex::new(Some(shutdown_tx)),
            join_handle: Mutex::new(Some(handle)),
        })
    }

    #[napi(getter)]
    pub fn url(&self) -> String {
        self.url.clone()
    }

    #[napi]
    pub async fn stop(&self) -> Result<()> {
        if let Some(tx) = self.shutdown_tx.lock().await.take() {
            let _ = tx.send(());
        }
        if let Some(handle) = self.join_handle.lock().await.take() {
            let _ = handle.await;
        }
        Ok(())
    }
}