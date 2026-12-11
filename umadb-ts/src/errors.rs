use napi::bindgen_prelude::*;
use umadb_dcb::DcbError;

pub fn map_dcb_error(err: DcbError) -> napi::Error {
    let tag = match &err {
        DcbError::IntegrityError(_) => "INTEGRITY_ERROR",
        DcbError::TransportError(_) => "TRANSPORT_ERROR",
        DcbError::AuthenticationError(_) => "AUTHENTICATION_ERROR",
        DcbError::InvalidArgument(_) => "INVALID_ARGUMENT",
        DcbError::CancelledByUser() => "CANCELLED_BY_USER",
        DcbError::CancelledByServer(_) => "CANCELLED_BY_SERVER",
        DcbError::Timeout() => "TIMEOUT_ERROR",
        _ => "DCB_ERROR",
    };
    napi::Error::new(Status::GenericFailure, format!("[{tag}] {err}"))
}

pub fn invalid_arg(msg: impl Into<String>) -> napi::Error {
    napi::Error::new(
        Status::InvalidArg,
        format!("[INVALID_ARGUMENT] {}", msg.into()),
    )
}