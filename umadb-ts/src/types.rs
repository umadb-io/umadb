use crate::errors::invalid_arg;
use napi::bindgen_prelude::*;
use napi_derive::napi;
use std::collections::HashMap;
use umadb_dcb::{
    DcbAppendCondition, DcbEvent, DcbQuery, DcbQueryItem, DcbSequencedEvent, TrackingInfo,
};
use uuid::Uuid;

const MAX_STR_BYTES: usize = 65_535;

pub fn bigint_to_u64(val: BigInt, field_name: &str) -> Result<u64> {
    let (signed, value, lossless) = val.get_u64();
    if signed {
        return Err(invalid_arg(format!("{field_name} must be non-negative")));
    }
    if !lossless {
        return Err(invalid_arg(format!("{field_name} exceeds u64::MAX")));
    }
    Ok(value)
}

fn validate_len(value: &str, field_name: &str) -> Result<()> {
    if value.len() > MAX_STR_BYTES {
        return Err(invalid_arg(format!(
            "{field_name} exceeds maximum length of {MAX_STR_BYTES} bytes"
        )));
    }
    Ok(())
}

#[napi(object)]
pub struct JsServerInfo {
    pub version: String,
    pub protocol_version: u32,
}

#[napi(object)]
pub struct JsClientOptions {
    pub ca_path: Option<String>,
    pub tls_domain: Option<String>,
    pub api_key: Option<String>,
    pub batch_size: Option<u32>,
}

#[napi(object)]
pub struct JsEvent {
    pub event_type: String,
    pub data: Uint8Array,
    pub tags: Option<Vec<String>>,
    pub uuid: Option<String>,
    pub metadata: Option<HashMap<String, String>>,
}

impl TryFrom<JsEvent> for DcbEvent {
    type Error = napi::Error;

    fn try_from(js: JsEvent) -> Result<Self> {
        validate_len(&js.event_type, "eventType")?;

        let mut ev = DcbEvent::default()
            .event_type(js.event_type)
            .data(js.data.to_vec());

        if let Some(tags) = js.tags {
            for tag in &tags {
                validate_len(tag, "tag")?;
            }
            ev = ev.tags(tags);
        }

        if let Some(uuid_str) = js.uuid {
            let parsed = Uuid::parse_str(&uuid_str)
                .map_err(|e| invalid_arg(format!("Invalid UUID '{uuid_str}': {e}")))?;
            ev = ev.uuid(parsed);
        }

        if let Some(meta) = js.metadata {
            for (k, v) in meta {
                validate_len(&k, "metadata key")?;
                validate_len(&v, "metadata value")?;
                ev = ev.metadata_entry(k, v);
            }
        }

        Ok(ev)
    }
}

#[napi(object)]
pub struct JsTrackingInfo {
    pub source: String,
    pub position: BigInt,
}

impl TryFrom<JsTrackingInfo> for TrackingInfo {
    type Error = napi::Error;

    fn try_from(js: JsTrackingInfo) -> Result<Self> {
        Ok(TrackingInfo {
            source: js.source,
            position: bigint_to_u64(js.position, "trackingInfo.position")?,
        })
    }
}

impl From<TrackingInfo> for JsTrackingInfo {
    fn from(info: TrackingInfo) -> Self {
        JsTrackingInfo {
            source: info.source,
            position: BigInt::from(info.position),
        }
    }
}

#[napi(object)]
pub struct JsSequencedEvent {
    pub position: BigInt,
    pub event: JsEvent,
    pub tracking_info: Option<JsTrackingInfo>,
}

impl From<DcbSequencedEvent> for JsSequencedEvent {
    fn from(seq: DcbSequencedEvent) -> Self {
        let ev = seq.event;
        let metadata_map: HashMap<String, String> = ev.metadata.into_iter().collect();

        JsSequencedEvent {
            position: BigInt::from(seq.position),
            event: JsEvent {
                event_type: ev.event_type,
                data: Uint8Array::from(ev.data),
                tags: Some(ev.tags),
                uuid: ev.uuid.map(|u| u.to_string()),
                metadata: Some(metadata_map),
            },
            tracking_info: seq.tracking_info.map(JsTrackingInfo::from),
        }
    }
}

#[napi(object)]
pub struct JsQueryItem {
    pub types: Option<Vec<String>>,
    pub tags: Option<Vec<String>>,
}

#[napi(object)]
pub struct JsQuery {
    pub items: Vec<JsQueryItem>,
}

impl From<JsQuery> for DcbQuery {
    fn from(js: JsQuery) -> Self {
        let mut q = DcbQuery::new();
        for item in js.items {
            let mut dcb_item = DcbQueryItem::new();
            if let Some(types) = item.types {
                dcb_item = dcb_item.types(types);
            }
            if let Some(tags) = item.tags {
                dcb_item = dcb_item.tags(tags);
            }
            q = q.item(dcb_item);
        }
        q
    }
}

#[napi(object)]
pub struct JsAppendCondition {
    pub fail_if_events_match: JsQuery,
    pub after: Option<BigInt>,
}

impl TryFrom<JsAppendCondition> for DcbAppendCondition {
    type Error = napi::Error;

    fn try_from(js: JsAppendCondition) -> Result<Self> {
        let query: DcbQuery = js.fail_if_events_match.into();
        let mut cond = DcbAppendCondition::new(query);
        if let Some(after) = js.after {
            cond = cond.after(Some(bigint_to_u64(after, "condition.after")?));
        }
        Ok(cond)
    }
}

#[napi(object)]
pub struct JsReadOptions {
    pub query: Option<JsQuery>,
    pub after: Option<BigInt>,
    pub backwards: Option<bool>,
    pub limit: Option<u32>,
}

#[napi(object)]
pub struct JsSubscribeOptions {
    pub query: Option<JsQuery>,
    pub after: Option<BigInt>,
}

#[napi(string_enum)]
pub enum JsServingStatus {
    Unknown,
    Serving,
    NotServing,
    ServiceUnknown,
}