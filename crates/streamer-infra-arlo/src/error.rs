//! Translation layer between `arlo_rs::error::ArloError` and the
//! domain-level [`DomainError`].
//!
//! Keeps infrastructure error variants out of the domain crate while
//! preserving enough context for diagnostics. Specific variants
//! (`DeviceNotFound`) map to dedicated domain variants where the
//! application layer can act on them; the rest fall through to
//! [`DomainError::AdapterTransport`].

use arlo_rs::error::ArloError;
use arlo_rs::models::error_codes::ErrorAction;
use streamer_domain::error::{DomainError, sanitize_reason};

/// Arlo error code returned by `sipInfo` while the mobile app views the
/// camera over RTSP: "RTSP Streaming in progress, SIP Streaming is not
/// allowed, try after some time" (captured live 2026-09-27).
const ARLO_STREAM_BUSY: u32 = 14001;

/// Map an [`ArloError`] into a [`DomainError`].
#[must_use]
pub fn arlo_to_domain(err: ArloError) -> DomainError {
    if is_stream_busy(&err) {
        return DomainError::CameraBusy(sanitize_reason(&err.to_string()));
    }
    if is_rate_limited(&err) {
        return DomainError::RateLimited(sanitize_reason(&err.to_string()));
    }
    match err {
        ArloError::DeviceNotFound(d) => DomainError::UnknownCamera(sanitize_reason(&d)),
        // Cloud-sourced text: control characters removed, length bounded.
        other => DomainError::adapter_transport(other),
    }
}

/// HTTP 429 Too Many Requests, from Arlo itself or its Cloudflare edge.
const TOO_MANY_REQUESTS: u16 = 429;

/// A 429, whether as a bare HTTP failure (Cloudflare's 1015 block page) or
/// in an Arlo envelope.
pub(crate) fn is_rate_limited(err: &ArloError) -> bool {
    match err {
        ArloError::HttpError { status, .. } => status.as_u16() == TOO_MANY_REQUESTS,
        ArloError::ApiError { code, .. } => *code == i32::from(TOO_MANY_REQUESTS),
        _ => false,
    }
}

/// arlo-rs (≥ 0.2.1) keeps Arlo's own code structured on the error.
fn is_stream_busy(err: &ArloError) -> bool {
    matches!(
        err,
        ArloError::ApiError {
            error: Some(ARLO_STREAM_BUSY),
            ..
        }
    )
}

/// Arlo's code for "Your session has expired", seen on `sipInfo` with an
/// HTTP 401 (2026-12-17). arlo-rs does not know it.
const ARLO_SESSION_EXPIRED: u32 = 2015;

/// Whether Arlo refused the session itself, so that only a new login
/// helps.
pub(crate) fn is_session_rejected(err: &ArloError) -> bool {
    err.action() == ErrorAction::Reauth
        || matches!(
            err,
            ArloError::ApiError {
                error: Some(ARLO_SESSION_EXPIRED),
                ..
            }
        )
}

/// Whether Arlo said in so many words that the session is over: an HTTP
/// 401 or its own code. Other refusals [`is_session_rejected`] covers can
/// be about the request.
pub(crate) fn is_expired(err: &ArloError) -> bool {
    is_session_rejected(err)
        && match err {
            ArloError::HttpError { status, .. } => status.as_u16() == 401,
            ArloError::ApiError { code, error, .. } => {
                *error == Some(ARLO_SESSION_EXPIRED) || (error.is_none() && *code == 401)
            }
            _ => false,
        }
}

/// What Arlo answers on a dead session, for a call that is not sent
/// because the session is known to be dead. The text is Arlo's: the
/// container's log watcher restarts the daemon on it.
pub(crate) fn session_expired() -> ArloError {
    ArloError::ApiError {
        code: 401,
        error: Some(ARLO_SESSION_EXPIRED),
        message: "Your session has expired.".to_string(),
    }
}

/// The status and code of a failed Arlo call, for the log: never Arlo's
/// words, which may name the account and which the container's log watcher
/// reacts to.
pub(crate) fn shape(err: &ArloError) -> String {
    match err {
        ArloError::HttpError { status, body } => {
            let code = serde_json::from_str::<serde_json::Value>(body)
                .ok()
                .and_then(|v| {
                    let code = v
                        .pointer("/data/error")
                        .or_else(|| v.pointer("/meta/error"))?;
                    code.as_u64()
                        .or_else(|| code.as_str().and_then(|s| s.parse().ok()))
                });
            match code {
                Some(code) => format!("HTTP {}, code {code}", status.as_u16()),
                None => format!("HTTP {}", status.as_u16()),
            }
        }
        ArloError::ApiError { code, error, .. } => match error {
            Some(error) => format!("status {code}, code {error}"),
            None => format!("status {code}"),
        },
        ArloError::NetworkError(_) => "network failure".to_string(),
        ArloError::Timeout(_) => "timeout".to_string(),
        ArloError::AuthError(_) => "login not possible".to_string(),
        _ => "unexpected answer".to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stream_busy_code_maps_to_camera_busy() {
        let structured = ArloError::ApiError {
            code: 500,
            error: Some(ARLO_STREAM_BUSY),
            message: "RTSP Streaming in progress".to_string(),
        };
        assert!(matches!(
            arlo_to_domain(structured),
            DomainError::CameraBusy(_)
        ));
    }

    #[test]
    fn other_api_errors_stay_adapter_transport() {
        let other = ArloError::ApiError {
            code: 500,
            error: Some(2059),
            message: "Base station is not responding.".to_string(),
        };
        assert!(matches!(
            arlo_to_domain(other),
            DomainError::AdapterTransport(_)
        ));
    }

    #[test]
    fn device_not_found_maps_to_unknown_camera() {
        let err = ArloError::DeviceNotFound("CAM1".to_string());
        match arlo_to_domain(err) {
            DomainError::UnknownCamera(id) => assert_eq!(id, "CAM1"),
            other => panic!("expected UnknownCamera, got {other:?}"),
        }
    }

    #[test]
    fn auth_error_maps_to_adapter_transport() {
        let err = ArloError::AuthError("bad creds".to_string());
        assert!(matches!(
            arlo_to_domain(err),
            DomainError::AdapterTransport(_)
        ));
    }

    #[test]
    fn timeout_maps_to_adapter_transport() {
        let err = ArloError::Timeout("rtsp 30s".to_string());
        assert!(matches!(
            arlo_to_domain(err),
            DomainError::AdapterTransport(_)
        ));
    }

    #[test]
    fn adapter_transport_preserves_error_message() {
        let err = ArloError::ScraperError("captcha required".to_string());
        match arlo_to_domain(err) {
            DomainError::AdapterTransport(msg) => assert!(msg.contains("captcha")),
            other => panic!("expected AdapterTransport, got {other:?}"),
        }
    }

    /// Cloudflare's 1015 block arrives as a bare 429; Arlo can also put
    /// 429 in its envelope.
    #[test]
    fn a_429_maps_to_rate_limited() {
        let cloudflare = ArloError::HttpError {
            status: reqwest::StatusCode::TOO_MANY_REQUESTS,
            body: r#"{"cloudflare_error":true,"error_code":1015}"#.to_string(),
        };
        assert!(matches!(
            arlo_to_domain(cloudflare),
            DomainError::RateLimited(_)
        ));
        let envelope = ArloError::ApiError {
            code: 429,
            error: None,
            message: "Too many requests".to_string(),
        };
        assert!(matches!(
            arlo_to_domain(envelope),
            DomainError::RateLimited(_)
        ));
        let other = ArloError::HttpError {
            status: reqwest::StatusCode::SERVICE_UNAVAILABLE,
            body: String::new(),
        };
        assert!(matches!(
            arlo_to_domain(other),
            DomainError::AdapterTransport(_)
        ));
    }
}
