use crate::errors::map_dcb_error;
use crate::types::*;
use futures::StreamExt;
use napi::bindgen_prelude::*;
use napi_derive::napi;
use std::sync::Mutex as StdMutex;
use std::time::Duration;
use tokio::sync::Mutex as AsyncMutex;
use umadb_client::{AsyncHealthWatch, AsyncUmaDbClient, ServingStatus, UmaDbClient};
use umadb_dcb::{
    DcbAppendCondition, DcbEvent, DcbEventStoreAsync, DcbQuery, DcbReadResponseAsync,
    DcbSubscriptionAsync, StreamCancelHandle, TrackingInfo,
};

fn timeout_ms_to_duration(timeout_ms: u32) -> Duration {
    Duration::from_millis(timeout_ms as u64)
}

#[napi]
pub struct NativeReadStream {
    inner: AsyncMutex<Option<Box<dyn DcbReadResponseAsync + Send + 'static>>>,
    cancel_handle: StdMutex<Option<StreamCancelHandle>>,
}

#[napi]
impl NativeReadStream {
    #[napi]
    pub async fn next(&self) -> Result<Option<JsSequencedEvent>> {
        let mut guard = self.inner.lock().await;
        let Some(stream) = guard.as_mut() else {
            return Ok(None);
        };
        match stream.next().await {
            Some(Ok(ev)) => Ok(Some(ev.into())),
            Some(Err(e)) => Err(map_dcb_error(e)),
            None => Ok(None),
        }
    }

    #[napi]
    pub async fn next_batch(&self) -> Result<Vec<JsSequencedEvent>> {
        let mut guard = self.inner.lock().await;
        let Some(stream) = guard.as_mut() else {
            return Ok(Vec::new());
        };
        let batch = stream.next_batch().await.map_err(map_dcb_error)?;
        Ok(batch.into_iter().map(JsSequencedEvent::from).collect())
    }

    #[napi]
    pub async fn next_batch_timeout(&self, timeout_ms: u32) -> Result<Vec<JsSequencedEvent>> {
        let mut guard = self.inner.lock().await;
        let Some(stream) = guard.as_mut() else {
            return Ok(Vec::new());
        };
        let batch = stream
            .next_batch_timeout(timeout_ms_to_duration(timeout_ms))
            .await
            .map_err(map_dcb_error)?;
        Ok(batch.into_iter().map(JsSequencedEvent::from).collect())
    }

    #[napi]
    pub async fn head(&self) -> Result<Option<BigInt>> {
        let mut guard = self.inner.lock().await;
        let Some(stream) = guard.as_mut() else {
            return Ok(None);
        };
        let pos = stream.head().await.map_err(map_dcb_error)?;
        Ok(pos.map(BigInt::from))
    }

    #[napi]
    pub fn cancel(&self) {
        if let Ok(mut guard) = self.cancel_handle.lock() {
            if let Some(handle) = guard.take() {
                handle.cancel();
            }
        }
    }
}

#[napi]
pub struct NativeSubscription {
    inner: AsyncMutex<Option<Box<dyn DcbSubscriptionAsync + Send + 'static>>>,
    cancel_handle: StdMutex<Option<StreamCancelHandle>>,
}

#[napi]
impl NativeSubscription {
    #[napi]
    pub async fn next(&self) -> Result<Option<JsSequencedEvent>> {
        let mut guard = self.inner.lock().await;
        let Some(stream) = guard.as_mut() else {
            return Ok(None);
        };
        match stream.next().await {
            Some(Ok(ev)) => Ok(Some(ev.into())),
            Some(Err(e)) => Err(map_dcb_error(e)),
            None => Ok(None),
        }
    }

    #[napi]
    pub async fn next_batch(&self) -> Result<Vec<JsSequencedEvent>> {
        let mut guard = self.inner.lock().await;
        let Some(stream) = guard.as_mut() else {
            return Ok(Vec::new());
        };
        let batch = stream.next_batch().await.map_err(map_dcb_error)?;
        Ok(batch.into_iter().map(JsSequencedEvent::from).collect())
    }

    #[napi]
    pub async fn next_batch_timeout(&self, timeout_ms: u32) -> Result<Vec<JsSequencedEvent>> {
        let mut guard = self.inner.lock().await;
        let Some(stream) = guard.as_mut() else {
            return Ok(Vec::new());
        };
        let batch = stream
            .next_batch_timeout(timeout_ms_to_duration(timeout_ms))
            .await
            .map_err(map_dcb_error)?;
        Ok(batch.into_iter().map(JsSequencedEvent::from).collect())
    }

    #[napi]
    pub fn cancel(&self) {
        if let Ok(mut guard) = self.cancel_handle.lock() {
            if let Some(handle) = guard.take() {
                handle.cancel();
            }
        }
    }
}

#[napi]
pub struct NativeHealthWatch {
    inner: AsyncMutex<Option<AsyncHealthWatch>>,
    cancel_handle: StdMutex<Option<StreamCancelHandle>>,
}

#[napi]
impl NativeHealthWatch {
    #[napi]
    pub async fn next(&self) -> Result<Option<JsServingStatus>> {
        let mut guard = self.inner.lock().await;
        let Some(watch) = guard.as_mut() else {
            return Ok(None);
        };
        match watch.next().await {
            Ok(Some(status)) => Ok(Some(map_serving_status(status))),
            Ok(None) => Ok(None),
            Err(e) => Err(map_dcb_error(e)),
        }
    }

    #[napi]
    pub async fn next_timeout(&self, timeout_ms: u32) -> Result<Option<JsServingStatus>> {
        let mut guard = self.inner.lock().await;
        let Some(watch) = guard.as_mut() else {
            return Ok(None);
        };
        match watch.next_timeout(timeout_ms_to_duration(timeout_ms)).await {
            Ok(Some(status)) => Ok(Some(map_serving_status(status))),
            Ok(None) => Ok(None),
            Err(e) => Err(map_dcb_error(e)),
        }
    }

    #[napi]
    pub fn cancel(&self) {
        if let Ok(mut guard) = self.cancel_handle.lock() {
            if let Some(handle) = guard.take() {
                handle.cancel();
            }
        }
    }
}

fn map_serving_status(status: ServingStatus) -> JsServingStatus {
    match status {
        ServingStatus::Serving => JsServingStatus::Serving,
        ServingStatus::NotServing => JsServingStatus::NotServing,
        ServingStatus::ServiceUnknown => JsServingStatus::ServiceUnknown,
        _ => JsServingStatus::Unknown,
    }
}

#[napi(object)]
pub struct JsReadWithHeadResult {
    pub events: Vec<JsSequencedEvent>,
    pub head: Option<BigInt>,
}

#[napi]
pub struct NativeClient {
    inner: AsyncUmaDbClient,
}

#[napi]
impl NativeClient {
    #[napi(factory)]
    pub async fn connect(url: String, options: Option<JsClientOptions>) -> Result<Self> {
        let mut builder = UmaDbClient::new(url);
        if let Some(opts) = options {
            if let Some(ca) = opts.ca_path {
                builder = builder.ca_path(ca);
            }
            if let Some(domain) = opts.tls_domain {
                builder = builder.tls_domain(domain);
            }
            if let Some(key) = opts.api_key {
                builder = builder.api_key(key);
            }
            if let Some(batch) = opts.batch_size {
                builder = builder.batch_size(batch);
            }
        }

        let inner = builder.connect_async().await.map_err(map_dcb_error)?;
        Ok(Self { inner })
    }

    #[napi]
    pub async fn url(&self) -> String {
        self.inner.url().await
    }

    #[napi]
    pub async fn get_server_info(&self) -> Result<JsServerInfo> {
        let info = self.inner.get_server_info().await.map_err(map_dcb_error)?;
        Ok(JsServerInfo {
            version: info.version,
            protocol_version: info.protocol_version,
        })
    }

    #[napi]
    pub fn close(&self) {
        self.inner.close();
    }

    #[napi]
    pub async fn append(
        &self,
        events: Vec<JsEvent>,
        condition: Option<JsAppendCondition>,
        tracking_info: Option<JsTrackingInfo>,
    ) -> Result<BigInt> {
        let dcb_events: Vec<DcbEvent> = events
            .into_iter()
            .map(DcbEvent::try_from)
            .collect::<Result<Vec<_>>>()?;

        let dcb_cond: Option<DcbAppendCondition> =
            condition.map(DcbAppendCondition::try_from).transpose()?;

        let dcb_tracking: Option<TrackingInfo> =
            tracking_info.map(TrackingInfo::try_from).transpose()?;

        let pos = self
            .inner
            .append(dcb_events, dcb_cond, dcb_tracking)
            .await
            .map_err(map_dcb_error)?;

        Ok(BigInt::from(pos))
    }

    #[napi]
    pub async fn read(&self, options: Option<JsReadOptions>) -> Result<NativeReadStream> {
        let (query, backwards, after, limit) = match options {
            Some(opts) => {
                let q = opts.query.map(DcbQuery::from);
                let after = opts
                    .after
                    .map(|a| bigint_to_u64(a, "after"))
                    .transpose()?;
                (q, opts.backwards.unwrap_or(false), after, opts.limit)
            }
            None => (None, false, None, None),
        };

        let resp = self
            .inner
            .read(query, backwards, after, limit)
            .await
            .map_err(map_dcb_error)?;

        let handle = resp.cancel_handle();
        Ok(NativeReadStream {
            inner: AsyncMutex::new(Some(resp)),
            cancel_handle: StdMutex::new(handle),
        })
    }

    #[napi]
    pub async fn read_with_head(
        &self,
        options: Option<JsReadOptions>,
    ) -> Result<JsReadWithHeadResult> {
        let (query, backwards, after, limit) = match options {
            Some(opts) => {
                let q = opts.query.map(DcbQuery::from);
                let after = opts
                    .after
                    .map(|a| bigint_to_u64(a, "after"))
                    .transpose()?;
                (q, opts.backwards.unwrap_or(false), after, opts.limit)
            }
            None => (None, false, None, None),
        };

        let (events, head) = self
            .inner
            .read_with_head(query, after, backwards, limit)
            .await
            .map_err(map_dcb_error)?;

        Ok(JsReadWithHeadResult {
            events: events.into_iter().map(JsSequencedEvent::from).collect(),
            head: head.map(BigInt::from),
        })
    }

    #[napi]
    pub async fn subscribe(
        &self,
        options: Option<JsSubscribeOptions>,
    ) -> Result<NativeSubscription> {
        let (query, after) = match options {
            Some(opts) => (
                opts.query.map(DcbQuery::from),
                opts.after
                    .map(|a| bigint_to_u64(a, "after"))
                    .transpose()?,
            ),
            None => (None, None),
        };

        let sub = self
            .inner
            .subscribe(query, after)
            .await
            .map_err(map_dcb_error)?;

        let handle = sub.cancel_handle();
        Ok(NativeSubscription {
            inner: AsyncMutex::new(Some(sub)),
            cancel_handle: StdMutex::new(handle),
        })
    }

    #[napi]
    pub async fn head(&self) -> Result<Option<BigInt>> {
        let pos = self.inner.head().await.map_err(map_dcb_error)?;
        Ok(pos.map(BigInt::from))
    }

    #[napi]
    pub async fn get_tracking_info(&self, source: String) -> Result<Option<BigInt>> {
        let pos = self
            .inner
            .get_tracking_info(&source)
            .await
            .map_err(map_dcb_error)?;
        Ok(pos.map(BigInt::from))
    }

    #[napi]
    pub async fn check_health(&self, service: Option<String>) -> Result<JsServingStatus> {
        let svc = service.unwrap_or_default();
        let status = self
            .inner
            .check_health(&svc)
            .await
            .map_err(map_dcb_error)?;
        Ok(map_serving_status(status))
    }

    #[napi]
    pub async fn watch_health(&self, service: Option<String>) -> Result<NativeHealthWatch> {
        let svc = service.unwrap_or_default();
        let watch = self
            .inner
            .watch_health(&svc)
            .await
            .map_err(map_dcb_error)?;

        let handle = watch.cancel_handle();
        Ok(NativeHealthWatch {
            inner: AsyncMutex::new(Some(watch)),
            cancel_handle: StdMutex::new(handle),
        })
    }
}