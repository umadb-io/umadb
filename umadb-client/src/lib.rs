use async_trait::async_trait;
use futures::Stream;
use futures::ready;
use std::collections::VecDeque;
use std::fs;
use std::path::PathBuf;
use std::pin::Pin;
use std::str::FromStr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::{Context, Poll};
use tonic::Request;
use tonic::metadata::MetadataValue;
use tonic::transport::{Certificate, Channel, ClientTlsConfig, Endpoint};
use prost::Message;
use tonic_health::pb::HealthCheckRequest;
pub use tonic_health::pb::health_check_response::ServingStatus;
use tonic_health::pb::health_client::HealthClient;

use tokio::runtime::{Handle, Runtime};
use umadb_dcb::{
    DcbAppendCondition, DcbError, DcbEvent, DcbEventStoreAsync, DcbEventStoreSync, DcbQuery,
    DcbReadResponseAsync, DcbReadResponseSync, DcbResult, DcbSequencedEvent, DcbSubscriptionAsync,
    DcbSubscriptionSync, ShutdownStatus, StreamCancelHandle, TrackingInfo,
};
use umadb_proto::{connection_window_bytes, div_2_ceil_u32, max_message_bytes, mul_1_2_nearest_usize};
use futures::FutureExt;
use futures::future::BoxFuture;
use parking_lot::Mutex;
use rustc_hash::FxHashMap;
use std::sync::{Arc, Once, OnceLock};
use std::time::Duration;
use tokio::sync::watch;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerInfo {
    pub version: String,
    pub protocol_version: u32,
}

/// A global watch channel for shutdown/cancel signals.
static CANCEL_SENDER: OnceLock<watch::Sender<()>> = OnceLock::new();

/// Returns a receiver subscribed to the global cancel signal.
fn cancel_receiver() -> watch::Receiver<()> {
    let sender = CANCEL_SENDER.get_or_init(|| {
        let (tx, _rx) = watch::channel::<()>(());
        tx
    });
    sender.subscribe()
}

/// Sends the cancel signal to all receivers (e.g., on Ctrl-C).
pub fn cancel_all_stream_responses() {
    if let Some(sender) = CANCEL_SENDER.get() {
        let _ = sender.send(()); // ignore error if already closed
    }
}

static REGISTER_SIGINT: Once = Once::new();

pub fn register_cancel_sigint_handler() {
    REGISTER_SIGINT.call_once(|| {
        // Capture the current runtime handle; panic if none exists
        let handle = Handle::current();

        // Spawn a detached task on that runtime
        handle.spawn(async {
            if tokio::signal::ctrl_c().await.is_ok() {
                cancel_all_stream_responses();
            }
        });
    });
}

pub trait ShutdownEvaluator {
    // These methods act as "getters" for the underlying watch channels
    fn cancel_channel(&self) -> &watch::Receiver<()>;
    fn local_cancel_channel(&self) -> &watch::Receiver<()>;
    fn is_ended(&self) -> bool;

    fn evaluate_shutdown(&self) -> ShutdownStatus {
        // 1. Prioritize user cancellations (Ctrl-C / interrupt triggers)
        if self.cancel_channel().has_changed().unwrap_or(false)
            || self.local_cancel_channel().has_changed().unwrap_or(false)
        {
            return ShutdownStatus::CancelledByUser;
        }

        // 2. Fall back to graceful stop paths
        if self.is_ended() {
            return ShutdownStatus::StoppedGracefully;
        }

        ShutdownStatus::NotStopped
    }
}

pub trait IteratorWithTimeout {
    type Item;

    /// Pulls the next item, returning an explicit Timeout error if the window expires.
    fn next_timeout(&mut self, timeout: Duration) -> Option<Self::Item>;
}

fn convert_sequenced_events(
    events: impl IntoIterator<Item = umadb_proto::v1::SequencedEvent>, // Update type as needed
) -> DcbResult<VecDeque<DcbSequencedEvent>> {
    events
        .into_iter()
        // filter_map drops items that return None
        .filter_map(|e| {
            e.event.map(|ev| {
                // This block returns Result<DcbSequencedEvent, DcbError>
                DcbEvent::try_from(ev).map(|event| DcbSequencedEvent {
                    position: e.position,
                    event,
                    tracking_info: e.tracking_info.map(
                        |umadb_proto::v1::TrackingInfo { source, position }| TrackingInfo {
                            source,
                            position,
                        },
                    ),
                })
            })
        })
        // Collects into a Result, short-circuiting on the first Err
        .collect()
}

/// Async read response wrapper that provides batched access and head metadata
pub struct AsyncClientReadResponse {
    stream: tonic::Streaming<umadb_proto::v1::ReadResponse>,
    buffer: VecDeque<DcbSequencedEvent>,
    last_head: Option<Option<u64>>, // None = unknown yet; Some(x) = known
    ended: bool,
    cancel: watch::Receiver<()>,
    // Per-stream stop signal, affecting only this individual response.
    local_cancel_tx: Arc<watch::Sender<()>>,
    local_cancel: watch::Receiver<()>,
}

impl AsyncClientReadResponse {
    pub fn new(stream: tonic::Streaming<umadb_proto::v1::ReadResponse>) -> Self {
        let (local_cancel_tx, local_cancel) = watch::channel(());
        let local_cancel_tx = Arc::new(local_cancel_tx);
        Self {
            stream,
            buffer: VecDeque::new(),
            last_head: None,
            ended: false,
            cancel: cancel_receiver(),
            local_cancel_tx,
            local_cancel,
        }
    }

    /// Fetches the next batch if needed, filling the buffer
    async fn fetch_next_if_needed(&mut self) -> DcbResult<()> {
        if !self.buffer.is_empty() || self.ended {
            return Ok(());
        }

        tokio::select! {
            biased;
            _ = self.cancel.changed() => {
                self.ended = true;
                return Err(DcbError::CancelledByUser());
            }
            _ = self.local_cancel.changed() => {
                self.ended = true;
                return Err(DcbError::CancelledByUser());
            }
            msg = self.stream.message() => {
                match msg {
                    Ok(Some(resp)) => {
                        self.update_last_head(resp.head);
                        self.buffer = convert_sequenced_events(resp.events)?;
                    }
                    Ok(None) => self.ended = true,
                    Err(status) => return Err(umadb_proto::dcb_error_from_status(status)),
                }
            }
        }

        Ok(())
    }

    async fn fetch_next_if_needed_timeout(&mut self, timeout: Duration) -> DcbResult<()> {
        if !self.buffer.is_empty() || self.ended {
            return Ok(());
        }

        tokio::select! {
            biased;
            _ = self.cancel.changed() => {
                self.ended = true;
                return Err(DcbError::CancelledByUser());
            }
            _ = self.local_cancel.changed() => {
                self.ended = true;
                return Err(DcbError::CancelledByUser());
            }
            _ = tokio::time::sleep(timeout) => {
                return Err(DcbError::Timeout());
            }
            msg = self.stream.message() => {
                match msg {
                    Ok(Some(resp)) => {
                        self.update_last_head(resp.head);
                        self.buffer = convert_sequenced_events(resp.events)?;
                    }
                    Ok(None) => self.ended = true,
                    Err(status) => return Err(umadb_proto::dcb_error_from_status(status)),
                }
            }
        }

        Ok(())
    }

    fn update_last_head(&mut self, head: Option<u64>) {
        // println!("Setting 'last_head' to {:?}", &resp.head);
        if self.last_head.is_none() || self.last_head.unwrap().unwrap_or(0).lt(&head.unwrap_or(0)) {
            self.last_head = Some(head);
        }
    }
}

impl ShutdownEvaluator for AsyncClientReadResponse {
    fn cancel_channel(&self) -> &watch::Receiver<()> {
        &self.cancel
    }
    fn local_cancel_channel(&self) -> &watch::Receiver<()> {
        &self.local_cancel
    }
    fn is_ended(&self) -> bool {
        self.ended
    }
}

#[async_trait]
impl DcbReadResponseAsync for AsyncClientReadResponse {
    async fn head(&mut self) -> DcbResult<Option<u64>> {
        if let Some(h) = self.last_head {
            return Ok(h);
        }
        // Need to read at least one message to learn head
        self.fetch_next_if_needed().await?;
        Ok(self.last_head.unwrap_or(None))
    }

    async fn next_batch(&mut self) -> DcbResult<Vec<DcbSequencedEvent>> {
        if !self.buffer.is_empty() {
            return Ok(self.buffer.drain(..).collect());
        }

        self.fetch_next_if_needed().await?;

        if !self.buffer.is_empty() {
            return Ok(self.buffer.drain(..).collect());
        }

        Ok(Vec::new())
    }

    async fn next_batch_timeout(&mut self, timeout: Duration) -> DcbResult<Vec<DcbSequencedEvent>> {
        if !self.buffer.is_empty() {
            return Ok(self.buffer.drain(..).collect());
        }

        // Invoke the updated timeout select loop
        self.fetch_next_if_needed_timeout(timeout).await?;

        if !self.buffer.is_empty() {
            return Ok(self.buffer.drain(..).collect());
        }

        Ok(Vec::new())
    }

    fn cancel(&mut self) {
        let _ = self.local_cancel_tx.send(());
    }

    fn cancel_handle(&self) -> Option<StreamCancelHandle> {
        let tx = self.local_cancel_tx.clone();
        Some(StreamCancelHandle::new(move || {
            let _ = tx.send(());
        }))
    }

    fn check_shutdown_status(&self) -> ShutdownStatus {
        <Self as ShutdownEvaluator>::evaluate_shutdown(self)
    }
}

impl Stream for AsyncClientReadResponse {
    type Item = DcbResult<DcbSequencedEvent>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();

        loop {
            match this.evaluate_shutdown() {
                ShutdownStatus::CancelledByUser => {
                    this.buffer.clear();
                    // Explicitly bubble user cancellation up to the async stream collector
                    return Poll::Ready(Some(Err(DcbError::CancelledByUser())));
                }
                ShutdownStatus::StoppedGracefully => {
                    this.buffer.clear();
                    // Clean, silent stream end
                    return Poll::Ready(None);
                }
                ShutdownStatus::NotStopped => {}
            }

            // Return buffered event if available
            if let Some(ev) = this.buffer.pop_front() {
                return Poll::Ready(Some(Ok(ev)));
            }

            // Poll the underlying tonic::Streaming
            return match ready!(Pin::new(&mut this.stream).poll_next(cx)) {
                Some(Ok(resp)) => {
                    this.update_last_head(resp.head);
                    this.buffer = match convert_sequenced_events(resp.events) {
                        Ok(buf) => buf,
                        Err(err) => return Poll::Ready(Some(Err(err))),
                    };

                    // If the batch is empty, loop again to poll the next message
                    if this.buffer.is_empty() {
                        continue;
                    }

                    // Otherwise, return the first event
                    let ev = this.buffer.pop_front().unwrap();
                    Poll::Ready(Some(Ok(ev)))
                }
                Some(Err(status)) => {
                    this.ended = true;
                    Poll::Ready(Some(Err(umadb_proto::dcb_error_from_status(status))))
                }
                None => {
                    this.ended = true;
                    Poll::Ready(None)
                }
            };
        }
    }
}

// Async subscribe response wrapper: similar to AsyncClientReadResponse but without head
pub struct AsyncClientSubscription {
    stream: tonic::Streaming<umadb_proto::v1::SubscribeResponse>,
    buffer: VecDeque<DcbSequencedEvent>,
    ended: bool,
    cancel: watch::Receiver<()>,
    // Per-stream cancel signal, affecting only this individual subscription.
    local_cancel_tx: Arc<watch::Sender<()>>,
    local_cancel: watch::Receiver<()>,
}

impl AsyncClientSubscription {
    pub fn new(stream: tonic::Streaming<umadb_proto::v1::SubscribeResponse>) -> Self {
        let (local_stop_tx, local_cancel) = watch::channel(());
        let local_cancel_tx = Arc::new(local_stop_tx);
        Self {
            stream,
            buffer: VecDeque::new(),
            ended: false,
            cancel: cancel_receiver(),
            local_cancel_tx,
            local_cancel,
        }
    }

    async fn fetch_next_if_needed(&mut self, timeout: Duration) -> DcbResult<()> {
        if !self.buffer.is_empty() || self.ended {
            return Ok(());
        }

        tokio::select! {
            biased;
            _ = self.cancel.changed() => {
                self.ended = true;
                return Err(DcbError::CancelledByUser());
            }
            _ = self.local_cancel.changed() => {
                self.ended = true;
                return Err(DcbError::CancelledByUser());
            }
            _ = tokio::time::sleep(timeout) => {
                return Err(DcbError::Timeout());
            }
            msg = self.stream.message() => {
                match msg {
                    Ok(Some(resp)) => {
                        self.buffer = convert_sequenced_events(resp.events)?;
                    }
                    Ok(None) => self.ended = true,
                    Err(status) => return Err(umadb_proto::dcb_error_from_status(status)),
                }
            }
        }
        Ok(())
    }
}

impl ShutdownEvaluator for AsyncClientSubscription {
    fn cancel_channel(&self) -> &watch::Receiver<()> {
        &self.cancel
    }
    fn local_cancel_channel(&self) -> &watch::Receiver<()> {
        &self.local_cancel
    }
    fn is_ended(&self) -> bool {
        self.ended
    }
}

#[async_trait]
impl DcbSubscriptionAsync for AsyncClientSubscription {
    async fn next_batch(&mut self) -> DcbResult<Vec<DcbSequencedEvent>> {
        if !self.buffer.is_empty() {
            return Ok(self.buffer.drain(..).collect());
        }
        self.fetch_next_if_needed(Duration::from_secs(u64::MAX))
            .await?;
        if !self.buffer.is_empty() {
            return Ok(self.buffer.drain(..).collect());
        }
        Ok(Vec::new())
    }

    async fn next_batch_timeout(&mut self, timeout: Duration) -> DcbResult<Vec<DcbSequencedEvent>> {
        if !self.buffer.is_empty() {
            return Ok(self.buffer.drain(..).collect());
        }
        self.fetch_next_if_needed(timeout).await?;
        if !self.buffer.is_empty() {
            return Ok(self.buffer.drain(..).collect());
        }
        Ok(Vec::new())
    }

    fn cancel(&mut self) {
        let _ = self.local_cancel_tx.send(());
    }

    fn cancel_handle(&self) -> Option<StreamCancelHandle> {
        let tx = self.local_cancel_tx.clone();
        Some(StreamCancelHandle::new(move || {
            let _ = tx.send(());
        }))
    }

    fn check_shutdown_status(&self) -> ShutdownStatus {
        <Self as ShutdownEvaluator>::evaluate_shutdown(self)
    }
}

impl Stream for AsyncClientSubscription {
    type Item = DcbResult<DcbSequencedEvent>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();

        loop {
            match this.evaluate_shutdown() {
                ShutdownStatus::CancelledByUser => {
                    this.buffer.clear();
                    // Explicitly bubble user cancellation up to the async stream collector
                    return Poll::Ready(Some(Err(DcbError::CancelledByUser())));
                }
                ShutdownStatus::StoppedGracefully => {
                    this.buffer.clear();
                    // Clean, silent stream end
                    return Poll::Ready(None);
                }
                ShutdownStatus::NotStopped => {}
            }

            if let Some(ev) = this.buffer.pop_front() {
                return Poll::Ready(Some(Ok(ev)));
            }

            return match ready!(Pin::new(&mut this.stream).poll_next(cx)) {
                Some(Ok(resp)) => {
                    this.buffer = match convert_sequenced_events(resp.events) {
                        Ok(buf) => buf,
                        Err(err) => return Poll::Ready(Some(Err(err))),
                    };
                    if this.buffer.is_empty() {
                        continue;
                    }
                    let ev = this.buffer.pop_front().unwrap();
                    Poll::Ready(Some(Ok(ev)))
                }
                Some(Err(status)) => {
                    this.ended = true;
                    Poll::Ready(Some(Err(umadb_proto::dcb_error_from_status(status))))
                }
                None => {
                    this.ended = true;
                    Poll::Ready(None)
                }
            };
        }
    }
}

// Avoid duplication in sync "read response" and "subscription" code.
pub trait AsyncStreamBackend: Send + Unpin {
    fn next_batch_box(&mut self) -> BoxFuture<'_, DcbResult<Vec<DcbSequencedEvent>>>;
    fn next_batch_timeout_box(
        &mut self,
        timeout: Duration,
    ) -> BoxFuture<'_, DcbResult<Vec<DcbSequencedEvent>>>;
    fn cancel(&mut self);
    fn cancel_handle(&self) -> Option<StreamCancelHandle>;
    fn check_shutdown_status(&self) -> ShutdownStatus;
}

// Bridge to DcbReadResponseAsync.
impl AsyncStreamBackend for dyn DcbReadResponseAsync + Send + 'static {
    fn next_batch_box(&mut self) -> BoxFuture<'_, DcbResult<Vec<DcbSequencedEvent>>> {
        self.next_batch().boxed()
    }
    fn next_batch_timeout_box(
        &mut self,
        timeout: Duration,
    ) -> BoxFuture<'_, DcbResult<Vec<DcbSequencedEvent>>> {
        self.next_batch_timeout(timeout).boxed()
    }
    fn cancel(&mut self) {
        self.cancel();
    }
    fn cancel_handle(&self) -> Option<StreamCancelHandle> {
        DcbReadResponseAsync::cancel_handle(self)
    }
    fn check_shutdown_status(&self) -> ShutdownStatus {
        self.check_shutdown_status()
    }
}

// Bridge to DcbSubscriptionAsync.
impl AsyncStreamBackend for dyn DcbSubscriptionAsync + Send + 'static {
    fn next_batch_box(&mut self) -> BoxFuture<'_, DcbResult<Vec<DcbSequencedEvent>>> {
        self.next_batch().boxed()
    }
    fn next_batch_timeout_box(
        &mut self,
        timeout: Duration,
    ) -> BoxFuture<'_, DcbResult<Vec<DcbSequencedEvent>>> {
        self.next_batch_timeout(timeout).boxed()
    }
    fn cancel(&mut self) {
        self.cancel();
    }
    fn cancel_handle(&self) -> Option<StreamCancelHandle> {
        DcbSubscriptionAsync::cancel_handle(self)
    }
    fn check_shutdown_status(&self) -> ShutdownStatus {
        self.check_shutdown_status()
    }
}

pub struct SyncStreamEngine<A: AsyncStreamBackend + ?Sized> {
    pub rt: Handle,
    pub finished: bool,
    pub buffer: VecDeque<DcbSequencedEvent>,
    pub async_resp: Box<A>,
}

impl<A: AsyncStreamBackend + ?Sized> SyncStreamEngine<A> {
    pub fn new(rt: Handle, async_resp: Box<A>) -> Self {
        Self {
            rt,
            finished: false,
            buffer: VecDeque::new(),
            async_resp,
        }
    }

    /// Reusable implementation for standard Iterator::next()
    pub fn next_item(&mut self) -> Option<DcbResult<DcbSequencedEvent>> {
        // Process shutdown status inline to avoid mismatched type boundaries
        if !self.finished {
            match self.async_resp.check_shutdown_status() {
                ShutdownStatus::CancelledByUser => {
                    self.finished = true;
                    self.buffer.clear();
                    return Some(Err(DcbError::CancelledByUser()));
                }
                ShutdownStatus::StoppedGracefully => {
                    self.finished = true;
                    self.buffer.clear();
                    return None; // Clean iterator end!
                }
                ShutdownStatus::NotStopped => {}
            }
        }

        while self.buffer.is_empty() && !self.finished {
            let res = self.rt.block_on(self.async_resp.next_batch_box());
            match res {
                Ok(batch) => {
                    if batch.is_empty() {
                        self.finished = true;
                    } else {
                        self.buffer = batch.into();
                    }
                }
                Err(e) => return Some(Err(e)),
            }
        }

        self.buffer.pop_front().map(Ok)
    }

    /// The single, reusable implementation for IteratorWithTimeout::next_timeout()
    pub fn next_item_timeout(&mut self, timeout: Duration) -> Option<DcbResult<DcbSequencedEvent>> {
        if !self.finished {
            match self.async_resp.check_shutdown_status() {
                ShutdownStatus::CancelledByUser => {
                    self.finished = true;
                    self.buffer.clear();
                    return Some(Err(DcbError::CancelledByUser()));
                }
                ShutdownStatus::StoppedGracefully => {
                    self.finished = true;
                    self.buffer.clear();
                    return None; // Clean timeout end
                }
                ShutdownStatus::NotStopped => {}
            }
        }

        if let Some(ev) = self.buffer.pop_front() {
            return Some(Ok(ev));
        }

        if self.finished {
            return None;
        }

        let res = self
            .rt
            .block_on(self.async_resp.next_batch_timeout_box(timeout));
        match res {
            Ok(batch) => {
                if batch.is_empty() {
                    self.finished = true;
                } else {
                    self.buffer = batch.into();
                }
            }
            Err(DcbError::Timeout()) => return Some(Err(DcbError::Timeout())),
            Err(e) => return Some(Err(e)),
        }

        self.buffer.pop_front().map(Ok)
    }

    /// Centralized next_batch logic shared by all synchronous traits
    pub fn engine_next_batch(&mut self) -> DcbResult<Vec<DcbSequencedEvent>> {
        if !self.buffer.is_empty() {
            return Ok(self.buffer.drain(..).collect());
        }

        // Use the internal trait object bridge to load fresh logs
        let batch = self.rt.block_on(self.async_resp.next_batch_box())?;
        if batch.is_empty() {
            self.finished = true;
        } else {
            self.buffer = batch.into();
        }
        Ok(self.buffer.drain(..).collect())
    }

    /// Centralized next_batch_timeout logic
    pub fn engine_next_batch_timeout(
        &mut self,
        timeout: Duration,
    ) -> DcbResult<Vec<DcbSequencedEvent>> {
        if !self.buffer.is_empty() {
            return Ok(self.buffer.drain(..).collect());
        }

        let batch = self
            .rt
            .block_on(self.async_resp.next_batch_timeout_box(timeout))?;
        if batch.is_empty() {
            self.finished = true;
        } else {
            self.buffer = batch.into();
        }
        Ok(self.buffer.drain(..).collect())
    }
}

pub struct SyncClientReadResponse {
    engine: SyncStreamEngine<dyn DcbReadResponseAsync + Send + 'static>,
}

impl SyncClientReadResponse {
    pub fn new(rt: Handle, async_resp: Box<dyn DcbReadResponseAsync + Send + 'static>) -> Self {
        Self {
            engine: SyncStreamEngine::new(rt, async_resp),
        }
    }
}

impl Iterator for SyncClientReadResponse {
    type Item = DcbResult<DcbSequencedEvent>;

    fn next(&mut self) -> Option<Self::Item> {
        self.engine.next_item()
    }
}

impl IteratorWithTimeout for SyncClientReadResponse {
    type Item = DcbResult<DcbSequencedEvent>;

    fn next_timeout(&mut self, timeout: Duration) -> Option<Self::Item> {
        // Delegates directly to the generic engine, identical to the subscription!
        self.engine.next_item_timeout(timeout)
    }
}

impl DcbReadResponseSync for SyncClientReadResponse {
    fn head(&mut self) -> DcbResult<Option<u64>> {
        self.engine.rt.block_on(self.engine.async_resp.head())
    }

    fn collect_with_head(&mut self) -> DcbResult<(Vec<DcbSequencedEvent>, Option<u64>)> {
        let mut out = Vec::new();
        for result in self.by_ref() {
            out.push(result?);
        }
        Ok((out, self.head()?))
    }

    fn next_batch(&mut self) -> DcbResult<Vec<DcbSequencedEvent>> {
        self.engine.engine_next_batch()
    }

    fn cancel(&mut self) {
        self.engine.async_resp.cancel();
    }

    fn cancel_handle(&self) -> Option<StreamCancelHandle> {
        self.engine.async_resp.cancel_handle()
    }

    fn next_timeout(&mut self, timeout: Duration) -> Option<DcbResult<DcbSequencedEvent>> {
        <Self as IteratorWithTimeout>::next_timeout(self, timeout)
    }
}

pub struct SyncClientSubscription {
    engine: SyncStreamEngine<dyn DcbSubscriptionAsync + Send + 'static>,
}

impl SyncClientSubscription {
    pub fn new(rt: Handle, async_resp: Box<dyn DcbSubscriptionAsync + Send + 'static>) -> Self {
        Self {
            engine: SyncStreamEngine::new(rt, async_resp),
        }
    }
}

impl Iterator for SyncClientSubscription {
    type Item = DcbResult<DcbSequencedEvent>;

    fn next(&mut self) -> Option<Self::Item> {
        self.engine.next_item()
    }
}

impl IteratorWithTimeout for SyncClientSubscription {
    type Item = DcbResult<DcbSequencedEvent>;

    fn next_timeout(&mut self, timeout: Duration) -> Option<Self::Item> {
        self.engine.next_item_timeout(timeout)
    }
}

impl DcbSubscriptionSync for SyncClientSubscription {
    fn next_batch(&mut self) -> DcbResult<Vec<DcbSequencedEvent>> {
        self.engine.engine_next_batch()
    }

    fn next_batch_timeout(&mut self, timeout: Duration) -> DcbResult<Vec<DcbSequencedEvent>> {
        self.engine.engine_next_batch_timeout(timeout)
    }

    fn cancel(&mut self) {
        self.engine.async_resp.cancel();
    }

    fn cancel_handle(&self) -> Option<StreamCancelHandle> {
        self.engine.async_resp.cancel_handle()
    }

    fn next_timeout(&mut self, timeout: Duration) -> Option<DcbResult<DcbSequencedEvent>> {
        <Self as IteratorWithTimeout>::next_timeout(self, timeout)
    }
}

/// Tracks the streaming responses opened by a single client so they can all be
/// stopped together (e.g. when the client is closed or dropped).
///
/// Cloneable and shared: the client holds one, and every stream it opens holds a
/// [`StreamGuard`] that deregisters the stream when the response is dropped.
#[derive(Clone, Default)]
struct StreamRegistry {
    next_id: Arc<AtomicU64>,
    active: Arc<Mutex<FxHashMap<u64, StreamCancelHandle>>>,
}

impl StreamRegistry {
    /// Registers a stream's stop handle (if any) and returns a guard that
    /// deregisters it on drop.
    fn register(&self, handle: Option<StreamCancelHandle>) -> StreamGuard {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        if let Some(handle) = handle {
            self.active.lock().insert(id, handle);
        }
        StreamGuard {
            active: self.active.clone(),
            id,
        }
    }

    /// Cancels every currently-active stream and clears the registry.
    fn cancel_all(&self) {
        let mut lock = self.active.lock();
        for (_id, handle) in lock.drain() {
            handle.cancel();
        }
    }
}

/// Deregisters a single stream from its [`StreamRegistry`] when dropped.
struct StreamGuard {
    active: Arc<Mutex<FxHashMap<u64, StreamCancelHandle>>>,
    id: u64,
}

impl Drop for StreamGuard {
    fn drop(&mut self) {
        self.active.lock().remove(&self.id);
    }
}

/// Wraps a read response so it deregisters from the client's [`StreamRegistry`]
/// when dropped. All behaviour is delegated to the inner response.
struct RegisteredReadResponse {
    inner: Box<dyn DcbReadResponseAsync + Send + 'static>,
    _guard: StreamGuard,
}

impl Stream for RegisteredReadResponse {
    type Item = DcbResult<DcbSequencedEvent>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        // `Box<dyn ... + Unpin>` is `Unpin`, so it is safe to reborrow the inner box.
        Pin::new(&mut self.get_mut().inner).poll_next(cx)
    }
}

#[async_trait]
impl DcbReadResponseAsync for RegisteredReadResponse {
    async fn head(&mut self) -> DcbResult<Option<u64>> {
        self.inner.head().await
    }

    async fn next_batch(&mut self) -> DcbResult<Vec<DcbSequencedEvent>> {
        self.inner.next_batch().await
    }

    async fn next_batch_timeout(&mut self, timeout: Duration) -> DcbResult<Vec<DcbSequencedEvent>> {
        self.inner.next_batch_timeout(timeout).await
    }

    fn cancel(&mut self) {
        self.inner.cancel();
    }

    fn cancel_handle(&self) -> Option<StreamCancelHandle> {
        self.inner.cancel_handle()
    }

    fn check_shutdown_status(&self) -> ShutdownStatus {
        self.inner.check_shutdown_status()
    }
}

/// Wraps a subscription so it deregisters from the client's [`StreamRegistry`]
/// when dropped. All behaviour is delegated to the inner subscription.
struct RegisteredSubscription {
    inner: Box<dyn DcbSubscriptionAsync + Send + 'static>,
    _guard: StreamGuard,
}

impl Stream for RegisteredSubscription {
    type Item = DcbResult<DcbSequencedEvent>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Pin::new(&mut self.get_mut().inner).poll_next(cx)
    }
}

#[async_trait]
impl DcbSubscriptionAsync for RegisteredSubscription {
    async fn next_batch(&mut self) -> DcbResult<Vec<DcbSequencedEvent>> {
        self.inner.next_batch().await
    }

    async fn next_batch_timeout(&mut self, timeout: Duration) -> DcbResult<Vec<DcbSequencedEvent>> {
        self.inner.next_batch_timeout(timeout).await
    }

    fn cancel(&mut self) {
        self.inner.cancel();
    }

    fn cancel_handle(&self) -> Option<StreamCancelHandle> {
        self.inner.cancel_handle()
    }

    fn check_shutdown_status(&self) -> ShutdownStatus {
        self.inner.check_shutdown_status()
    }
}

/// Async health watch stream with cancel support.
///
/// Wraps a `tonic::Streaming<HealthCheckResponse>` and integrates with the
/// global and per-stream cancel channels so that the stream is automatically
/// cancelled when the client is closed/dropped or when the user explicitly
/// cancels it.
pub struct AsyncHealthWatch {
    stream: tonic::Streaming<tonic_health::pb::HealthCheckResponse>,
    ended: bool,
    cancel: watch::Receiver<()>,
    local_cancel_tx: Arc<watch::Sender<()>>,
    local_cancel: watch::Receiver<()>,
    _guard: Option<StreamGuard>,
}

impl AsyncHealthWatch {
    pub fn new(stream: tonic::Streaming<tonic_health::pb::HealthCheckResponse>) -> Self {
        let (local_cancel_tx, local_cancel) = watch::channel(());
        let local_cancel_tx = Arc::new(local_cancel_tx);
        Self {
            stream,
            ended: false,
            cancel: cancel_receiver(),
            local_cancel_tx,
            local_cancel,
            _guard: None,
        }
    }

    fn set_guard(&mut self, guard: StreamGuard) {
        self._guard = Some(guard);
    }

    /// Returns the next health status, blocking until one arrives or the
    /// stream ends / is cancelled.
    pub async fn next(&mut self) -> DcbResult<Option<ServingStatus>> {
        if self.ended {
            return Ok(None);
        }
        tokio::select! {
            biased;
            _ = self.cancel.changed() => {
                self.ended = true;
                Err(DcbError::CancelledByUser())
            }
            _ = self.local_cancel.changed() => {
                self.ended = true;
                Err(DcbError::CancelledByUser())
            }
            msg = self.stream.message() => {
                match msg {
                    Ok(Some(resp)) => {
                        Ok(Some(ServingStatus::try_from(resp.status).unwrap_or(ServingStatus::Unknown)))
                    }
                    Ok(None) => {
                        self.ended = true;
                        Ok(None)
                    }
                    Err(status) => Err(umadb_proto::dcb_error_from_status(status)),
                }
            }
        }
    }

    /// Returns the next health status with a timeout.
    pub async fn next_timeout(&mut self, timeout: Duration) -> DcbResult<Option<ServingStatus>> {
        if self.ended {
            return Ok(None);
        }
        tokio::select! {
            biased;
            _ = self.cancel.changed() => {
                self.ended = true;
                Err(DcbError::CancelledByUser())
            }
            _ = self.local_cancel.changed() => {
                self.ended = true;
                Err(DcbError::CancelledByUser())
            }
            _ = tokio::time::sleep(timeout) => {
                Err(DcbError::Timeout())
            }
            msg = self.stream.message() => {
                match msg {
                    Ok(Some(resp)) => {
                        Ok(Some(ServingStatus::try_from(resp.status).unwrap_or(ServingStatus::Unknown)))
                    }
                    Ok(None) => {
                        self.ended = true;
                        Ok(None)
                    }
                    Err(status) => Err(umadb_proto::dcb_error_from_status(status)),
                }
            }
        }
    }

    pub fn cancel(&mut self) {
        let _ = self.local_cancel_tx.send(());
    }

    pub fn cancel_handle(&self) -> Option<StreamCancelHandle> {
        let tx = self.local_cancel_tx.clone();
        Some(StreamCancelHandle::new(move || {
            let _ = tx.send(());
        }))
    }

    pub fn check_shutdown_status(&self) -> ShutdownStatus {
        if self.cancel.has_changed().unwrap_or(false)
            || self.local_cancel.has_changed().unwrap_or(false)
        {
            return ShutdownStatus::CancelledByUser;
        }
        if self.ended {
            return ShutdownStatus::StoppedGracefully;
        }
        ShutdownStatus::NotStopped
    }
}

/// Synchronous health watch stream.
///
/// Wraps an [`AsyncHealthWatch`] and blocks on a tokio [`Handle`] to provide
/// a synchronous iterator-like API.
pub struct SyncHealthWatch {
    rt: Handle,
    async_watch: AsyncHealthWatch,
    finished: bool,
}

impl SyncHealthWatch {
    pub fn new(rt: Handle, async_watch: AsyncHealthWatch) -> Self {
        Self {
            rt,
            async_watch,
            finished: false,
        }
    }

    /// Returns the next health status, blocking until one arrives.
    pub fn next(&mut self) -> DcbResult<Option<ServingStatus>> {
        if self.finished {
            return Ok(None);
        }
        match self.async_watch.check_shutdown_status() {
            ShutdownStatus::CancelledByUser => {
                self.finished = true;
                return Err(DcbError::CancelledByUser());
            }
            ShutdownStatus::StoppedGracefully => {
                self.finished = true;
                return Ok(None);
            }
            ShutdownStatus::NotStopped => {}
        }
        let result = self.rt.block_on(self.async_watch.next());
        if matches!(result, Ok(None)) {
            self.finished = true;
        }
        result
    }

    /// Returns the next health status with a timeout.
    pub fn next_timeout(&mut self, timeout: Duration) -> DcbResult<Option<ServingStatus>> {
        if self.finished {
            return Ok(None);
        }
        match self.async_watch.check_shutdown_status() {
            ShutdownStatus::CancelledByUser => {
                self.finished = true;
                return Err(DcbError::CancelledByUser());
            }
            ShutdownStatus::StoppedGracefully => {
                self.finished = true;
                return Ok(None);
            }
            ShutdownStatus::NotStopped => {}
        }
        let result = self.rt.block_on(self.async_watch.next_timeout(timeout));
        if matches!(result, Ok(None)) {
            self.finished = true;
        }
        result
    }

    pub fn cancel(&mut self) {
        self.async_watch.cancel();
    }

    pub fn cancel_handle(&self) -> Option<StreamCancelHandle> {
        self.async_watch.cancel_handle()
    }
}

#[derive(Clone, Debug, Default)]
pub struct ClientTlsOptions {
    pub domain: Option<String>,
    pub ca_pem: Option<Vec<u8>>, // trusted CA cert in PEM for self-signed setups
}

fn new_endpoint(
    url: String,
    tls: Option<ClientTlsOptions>,
) -> Result<Endpoint, tonic::transport::Error> {
    // Accept grpcs:// as an alias for https://
    let mut url_owned = url.to_string();
    if url_owned.starts_with("grpcs://") {
        url_owned = url_owned.replacen("grpcs://", "https://", 1);
    }

    let connection_window_bytes = connection_window_bytes();
    let stream_window_bytes = div_2_ceil_u32(connection_window_bytes);
    let mut endpoint = Endpoint::from_shared(url_owned)?
        .connect_timeout(Duration::from_secs(1))
        .tcp_nodelay(true)
        .http2_keep_alive_interval(Duration::from_secs(5))
        .keep_alive_timeout(Duration::from_secs(10))
        .initial_stream_window_size(Some(stream_window_bytes))
        .initial_connection_window_size(Some(connection_window_bytes));

    if let Some(opts) = tls {
        let mut cfg = ClientTlsConfig::new();
        if let Some(domain) = &opts.domain {
            cfg = cfg.domain_name(domain.clone());
        }
        if let Some(ca) = opts.ca_pem {
            cfg = cfg.ca_certificate(Certificate::from_pem(ca));
        }
        endpoint = endpoint.tls_config(cfg)?;
    } else if url.starts_with("https://") {
        // When using https without explicit options, still enable default TLS.
        endpoint = endpoint.tls_config(ClientTlsConfig::new())?;
    }

    Ok(endpoint)
}

async fn new_channel(
    url: String,
    tls: Option<ClientTlsOptions>,
) -> Result<Channel, tonic::transport::Error> {
    new_endpoint(url, tls)?.connect().await
}

// Async client implementation
pub struct AsyncUmaDbClient {
    url: String,
    client: umadb_proto::v1::dcb_client::DcbClient<Channel>,
    health_client: HealthClient<Channel>,
    batch_size: Option<u32>,
    tls_enabled: bool,
    api_key: Option<String>,
    // Tracks streams opened by this client so they can all be stopped on close/drop.
    registry: StreamRegistry,
    max_message_bytes: Option<usize>,
    server_info: Option<ServerInfo>,
}

impl AsyncUmaDbClient {
    pub async fn connect(
        url: String,
        ca_path: Option<String>,
        tls_domain: Option<String>,
        batch_size: Option<u32>,
        api_key: Option<String>,
    ) -> DcbResult<Self> {
        // Try to read the CA certificate.
        let ca_pem = {
            if let Some(ca_path) = ca_path {
                let ca_path = PathBuf::from(ca_path);
                Some(
                    fs::read(&ca_path)
                        .unwrap_or_else(|_| panic!("couldn't read cert_path: {:?}", ca_path)),
                )
            } else {
                None
            }
        };

        let client_tls_options = Some(ClientTlsOptions {
            domain: tls_domain,
            ca_pem,
        });

        let mut client = Self::connect_with_tls_options(
            url.clone(),
            client_tls_options,
            batch_size,
            api_key,
        )
        .await?;

        match client.fetch_server_info().await {
            Err(DcbError::NotImplemented(_)) => Ok(client),
            Err(e) => Err(e),
            Ok(server_info) => {
                client.server_info = Some(server_info);
                Ok(client)
            },
        }
    }

    pub async fn url(
        &self,
    ) -> String {
        self.url.clone()
    }

    pub async fn get_server_info(&self) -> DcbResult<ServerInfo> {
        match self.server_info.clone() {
            Some(server_info) => {Ok(server_info)}
            None => {Err(DcbError::NotImplemented("GetServerInfo not implemented by server".to_string()))}
        }
    }

    async fn fetch_server_info(&self) -> DcbResult<ServerInfo> {
        let mut client = self.client.clone();
        let body = umadb_proto::v1::ServerInfoRequest{};
        let req = self.add_auth(Request::new(body))?;
        let response = client
            .get_server_info(req)
            .await
            .map_err(umadb_proto::dcb_error_from_status)?
            .into_inner();
        Ok(ServerInfo{
            version: response.version,
            protocol_version: response.protocol_version,
        })
    }

    pub async fn subscribe(
        &self,
        query: Option<DcbQuery>,
        after: Option<u64>,
    ) -> DcbResult<Box<dyn DcbSubscriptionAsync + Send + 'static>> {
        let query_proto = query.map(|q| q.into());
        let mut client = self.client.clone();
        let req_body = umadb_proto::v1::SubscribeRequest {
            query: query_proto,
            after,
            batch_size: self.batch_size,
        };
        let req = self.add_auth(Request::new(req_body))?;
        let response = client
            .subscribe(req)
            .await
            .map_err(umadb_proto::dcb_error_from_status)?;
        let stream = response.into_inner();
        let inner: Box<dyn DcbSubscriptionAsync + Send + 'static> =
            Box::new(AsyncClientSubscription::new(stream));
        let guard = self.registry.register(inner.cancel_handle());
        Ok(Box::new(RegisteredSubscription {
            inner,
            _guard: guard,
        }))
    }

    /// Stops all streaming responses opened by this client.
    ///
    /// This affects only streams opened via this client instance's `read()` and
    /// `subscribe()` methods; it does not stop or otherwise affect the server, nor
    /// streams opened by other clients.
    pub fn close(&self) {
        self.registry.cancel_all();
    }

    /// Performs a unary health check for the given service name.
    ///
    /// Use an empty string (`""`) to check the overall server health, or pass a
    /// fully-qualified gRPC service name (e.g. `"umadb.v1.DCB"`) to check a
    /// specific service.
    pub async fn check_health(&self, service: &str) -> DcbResult<ServingStatus> {
        let mut client = self.health_client.clone();
        let request = Request::new(HealthCheckRequest {
            service: service.to_string(),
        });
        let response = client
            .check(request)
            .await
            .map_err(umadb_proto::dcb_error_from_status)?;
        let status = response.into_inner().status;
        Ok(ServingStatus::try_from(status).unwrap_or(ServingStatus::Unknown))
    }

    /// Opens a server-streaming health watch for the given service name.
    ///
    /// The server immediately sends the current serving status and then pushes
    /// updates whenever the status changes. Use an empty string (`""`) for
    /// overall server health.
    ///
    /// The returned [`AsyncHealthWatch`] is registered with this client's
    /// stream registry and will be automatically cancelled when the client is
    /// closed or dropped.
    pub async fn watch_health(&self, service: &str) -> DcbResult<AsyncHealthWatch> {
        let mut client = self.health_client.clone();
        let request = Request::new(HealthCheckRequest {
            service: service.to_string(),
        });
        let response = client
            .watch(request)
            .await
            .map_err(umadb_proto::dcb_error_from_status)?;
        let mut watch = AsyncHealthWatch::new(response.into_inner());
        let guard = self.registry.register(watch.cancel_handle());
        watch.set_guard(guard);
        Ok(watch)
    }

    async fn connect_with_tls_options(
        url: String,
        tls_options: Option<ClientTlsOptions>,
        batch_size: Option<u32>,
        api_key: Option<String>,
    ) -> DcbResult<Self> {
        let tls_enabled = url.starts_with("https://") || url.starts_with("grpcs://");
        match new_channel(url.clone(), tls_options).await {
            Ok(channel) => {
                let max_message_bytes = max_message_bytes();
                let client = {
                    let client = umadb_proto::v1::dcb_client::DcbClient::new(channel.clone());
                    if let Some(max_message_size) = max_message_bytes {
                        client
                            .max_decoding_message_size(mul_1_2_nearest_usize(max_message_size))
                            .max_encoding_message_size(max_message_size)
                    } else {
                        client
                    }
                };
                Ok(Self {
                    url,
                    client,
                    health_client: HealthClient::new(channel),
                    batch_size,
                    tls_enabled,
                    api_key,
                    registry: StreamRegistry::default(),
                    max_message_bytes,
                    server_info: None,
                })
            },
            Err(err) => {
                use std::error::Error;
                let mut msg = err.to_string();
                let mut prev = msg.clone();
                let mut source = err.source();
                while let Some(s) = source {
                    let segment = s.to_string();
                    // Skip duplicate segments produced by tonic's nested wrappers
                    if segment != prev {
                        msg = format!("{}: {}", msg, segment);
                        prev = segment;
                    }
                    source = s.source();
                }
                Err(DcbError::TransportError(msg))
            }
        }
    }

    fn add_auth<T>(&self, mut req: Request<T>) -> DcbResult<Request<T>> {
        if let Some(key) = &self.api_key {
            if !self.tls_enabled {
                return Err(DcbError::TransportError(
                    "API key configured but TLS is not enabled; refusing to send credentials over insecure channel".to_string(),
                ));
            }
            let token = MetadataValue::from_str(&format!("Bearer {}", key))
                .map_err(|e| DcbError::TransportError(format!("invalid API key: {}", e)))?;
            req.metadata_mut().insert("authorization", token);
        }
        Ok(req)
    }

    fn check_encoded_len(&self, body_len: usize, message_name: &str) -> DcbResult<()> {
        if let Some(max_message_bytes) = self.max_message_bytes {
            if body_len > max_message_bytes {
                return Err(DcbError::InvalidArgument(format!("{} is too large ({} > {} bytes)", message_name, body_len, max_message_bytes)));
            }
        };
        Ok(())
    }
}

#[async_trait]
impl DcbEventStoreAsync for AsyncUmaDbClient {
    // Async inherent methods: use the gRPC client directly (no trait required)
    async fn read<'a>(
        &'a self,
        query: Option<DcbQuery>,
        backwards: bool,
        after: Option<u64>,
        limit: Option<u32>,
    ) -> DcbResult<Box<dyn DcbReadResponseAsync + Send + 'static>> {
        let query_proto = query.map(|q| q.into());
        let (start, after) = match self.server_info {
            Some(_) => {(None, after)}
            None => {
                // For compatibility with servers <v0.8.2.
                let start = after.map(|after| {
                    if !backwards {
                        after.saturating_add(1)
                    } else {
                        after.saturating_sub(1)
                    }
                });
                (start, None)
            }
        };
        #[allow(deprecated)]
        let body = umadb_proto::v1::ReadRequest {
            query: query_proto,
            start,
            backwards: Some(backwards),
            limit,
            subscribe: None,
            batch_size: self.batch_size,
            after,
        };
        self.check_encoded_len(body.encoded_len(), "read request")?;
        let mut client = self.client.clone();
        let req = self.add_auth(Request::new(body))?;
        let response = client
            .read(req)
            .await
            .map_err(umadb_proto::dcb_error_from_status)?;
        let stream = response.into_inner();
        let inner: Box<dyn DcbReadResponseAsync + Send + 'static> =
            Box::new(AsyncClientReadResponse::new(stream));
        let guard = self.registry.register(inner.cancel_handle());
        Ok(Box::new(RegisteredReadResponse {
            inner,
            _guard: guard,
        }))
    }

    async fn head(&self) -> DcbResult<Option<u64>> {
        let mut client = self.client.clone();
        let body = umadb_proto::v1::HeadRequest {};
        self.check_encoded_len(body.encoded_len(), "head request")?;
        let req = self.add_auth(Request::new(body))?;
        match client.head(req).await {
            Ok(response) => Ok(response.into_inner().position),
            Err(status) => Err(umadb_proto::dcb_error_from_status(status)),
        }
    }

    async fn get_tracking_info(&self, source: &str) -> DcbResult<Option<u64>> {
        let mut client = self.client.clone();
        let body = umadb_proto::v1::TrackingRequest {
            source: source.to_string(),
        };
        self.check_encoded_len(body.encoded_len(), "tracking info request")?;
        let req = self.add_auth(Request::new(body))?;
        match client.get_tracking_info(req).await {
            Ok(response) => Ok(response.into_inner().position),
            Err(status) => Err(umadb_proto::dcb_error_from_status(status)),
        }
    }

    async fn append(
        &self,
        events: Vec<DcbEvent>,
        condition: Option<DcbAppendCondition>,
        tracking_info: Option<TrackingInfo>,
    ) -> DcbResult<u64> {
        let events_proto: Vec<umadb_proto::v1::Event> = events
            .into_iter()
            .map(umadb_proto::v1::Event::from)
            .collect();
        let condition_proto = condition.map(|c| umadb_proto::v1::AppendCondition {
            fail_if_events_match: Some(c.fail_if_events_match.into()),
            after: c.after,
        });
        let tracking_info_proto = tracking_info.map(|t| umadb_proto::v1::TrackingInfo {
            source: t.source,
            position: t.position,
        });
        let body = umadb_proto::v1::AppendRequest {
            events: events_proto,
            condition: condition_proto,
            tracking_info: tracking_info_proto,
        };
        self.check_encoded_len(body.encoded_len(), "append request")?;
        let mut client = self.client.clone();
        let req = self.add_auth(Request::new(body))?;
        match client.append(req).await {
            Ok(response) => Ok(response.into_inner().position),
            Err(status) => Err(umadb_proto::dcb_error_from_status(status)),
        }
    }
}

impl Drop for AsyncUmaDbClient {
    fn drop(&mut self) {
        // Signal all still-active streams to stop before the underlying channel
        // is torn down. This mirrors closing the client as a context manager.
        self.registry.cancel_all();
    }
}

// --- Sync wrapper around the async client ---
pub struct SyncUmaDbClient {
    async_client: AsyncUmaDbClient,
    handle: Handle,
    _runtime: Option<Runtime>, // Keeps runtime alive if we created it
}

impl SyncUmaDbClient {
    pub fn connect(
        url: String,
        ca_path: Option<String>,
        tls_domain: Option<String>,
        batch_size: Option<u32>,
        api_key: Option<String>,
    ) -> DcbResult<Self> {
        let (rt, handle) = Self::get_rt_handle();
        let async_client =
            handle.block_on(AsyncUmaDbClient::connect(url, ca_path, tls_domain, batch_size, api_key))?;
        Ok(Self {
            async_client,
            _runtime: rt, // Keep runtime alive for the client lifetime
            handle,
        })
    }

    pub fn url(
        &self,
    ) -> String {
        self.async_client.url.clone()
    }

    pub fn get_server_info(&self) -> DcbResult<ServerInfo> {
        match self.async_client.server_info.clone() {
            Some(server_info) => {Ok(server_info)}
            None => {Err(DcbError::NotImplemented("GetServerInfo not implemented by server".to_string()))}
        }
    }

    /// Subscribe to events starting from an optional position.
    /// This is a convenience wrapper around the async client's Subscribe RPC.
    /// The returned iterator yields events indefinitely until cancelled or the stream ends.
    pub fn subscribe(
        &self,
        query: Option<DcbQuery>,
        after: Option<u64>,
    ) -> DcbResult<Box<dyn DcbSubscriptionSync + Send + 'static>> {
        let async_subscription = self
            .handle
            .block_on(self.async_client.subscribe(query, after))?;

        // Use the updated engine-backed constructor
        Ok(Box::new(SyncClientSubscription::new(
            self.handle.clone(),
            async_subscription,
        )))
    }

    /// Stops all streaming responses opened by this client.
    ///
    /// Delegates to the underlying [`AsyncUmaDbClient`]; see its `close()` for
    /// details. Affects only streams opened by this client instance.
    pub fn close(&self) {
        self.async_client.close();
    }

    /// Performs a unary health check for the given service name.
    ///
    /// Use an empty string (`""`) to check the overall server health, or pass a
    /// fully-qualified gRPC service name (e.g. `"umadb.v1.DCB"`) to check a
    /// specific service.
    pub fn check_health(&self, service: &str) -> DcbResult<ServingStatus> {
        self.handle
            .block_on(self.async_client.check_health(service))
    }

    /// Opens a server-streaming health watch for the given service name.
    ///
    /// The server immediately sends the current serving status and then pushes
    /// updates whenever the status changes. Use an empty string (`""`) for
    /// overall server health.
    ///
    /// The returned [`SyncHealthWatch`] is registered with this client's
    /// stream registry and will be automatically cancelled when the client is
    /// closed or dropped.
    pub fn watch_health(&self, service: &str) -> DcbResult<SyncHealthWatch> {
        let async_watch = self
            .handle
            .block_on(self.async_client.watch_health(service))?;
        Ok(SyncHealthWatch::new(self.handle.clone(), async_watch))
    }

    fn get_rt_handle() -> (Option<Runtime>, Handle) {
        let (rt, handle) = {
            // Try to use an existing runtime first
            if let Ok(handle) = Handle::try_current() {
                (None, handle)
            } else {
                // No runtime → create and own one
                let rt = Runtime::new().expect("failed to create Tokio runtime");
                let handle = rt.handle().clone();
                (Some(rt), handle)
            }
        };
        (rt, handle)
    }
}

impl DcbEventStoreSync for SyncUmaDbClient {
    fn read(
        &self,
        query: Option<DcbQuery>,
        backwards: bool,
        after: Option<u64>,
        limit: Option<u32>,
    ) -> DcbResult<Box<dyn DcbReadResponseSync + Send + 'static>> {
        let async_read_response = self
            .handle
            .block_on(self.async_client.read(query, backwards, after, limit))?;

        // Use the updated engine-backed constructor
        Ok(Box::new(SyncClientReadResponse::new(
            self.handle.clone(),
            async_read_response,
        )))
    }

    fn head(&self) -> DcbResult<Option<u64>> {
        self.handle.block_on(self.async_client.head())
    }

    fn get_tracking_info(&self, source: &str) -> DcbResult<Option<u64>> {
        self.handle
            .block_on(self.async_client.get_tracking_info(source))
    }

    fn append(
        &self,
        events: Vec<DcbEvent>,
        condition: Option<DcbAppendCondition>,
        tracking_info: Option<TrackingInfo>,
    ) -> DcbResult<u64> {
        self.handle
            .block_on(self.async_client.append(events, condition, tracking_info))
    }
}

pub struct UmaDbClient {
    url: String,
    ca_path: Option<String>,
    tls_domain: Option<String>,
    batch_size: Option<u32>,
    api_key: Option<String>,
}

impl UmaDbClient {
    pub fn new(url: impl Into<String>) -> Self {
        Self {
            url: url.into(),
            ca_path: None,
            tls_domain: None,
            batch_size: None,
            api_key: None,
        }
    }

    pub fn ca_path(self, ca_path: impl Into<String>) -> Self {
        Self {
            ca_path: Some(ca_path.into()),
            ..self
        }
    }

    pub fn tls_domain(self, domain: impl Into<String>) -> Self {
        Self {
            tls_domain: Some(domain.into()),
            ..self
        }
    }

    pub fn api_key(self, api_key: impl Into<String>) -> Self {
        Self {
            api_key: Some(api_key.into()),
            ..self
        }
    }

    pub fn batch_size(self, batch_size: u32) -> Self {
        Self {
            batch_size: Some(batch_size),
            ..self
        }
    }

    pub fn connect(&self) -> DcbResult<SyncUmaDbClient> {
        let client = SyncUmaDbClient::connect(
            self.url.clone(),
            self.ca_path.clone(),
            self.tls_domain.clone(),
            self.batch_size,
            self.api_key.clone(),
        );
        client
    }
    pub async fn connect_async(&self) -> DcbResult<AsyncUmaDbClient> {
        let client = AsyncUmaDbClient::connect(
            self.url.clone(),
            self.ca_path.clone(),
            self.tls_domain.clone(),
            self.batch_size,
            self.api_key.clone(),
        )
        .await;
        client
    }
}
