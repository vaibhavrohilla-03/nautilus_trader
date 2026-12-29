// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
//  https://nautechsystems.io
//
//  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
//  You may not use this file except in compliance with the License.
//  You may obtain a copy of the License at https://www.gnu.org/licenses/lgpl-3.0.en.html
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.
// -------------------------------------------------------------------------------------------------

//! Error sanitization and `CommandFailure` classification for Kite REST errors.

use kiteconnect::error::{Error, ErrorKind, sanitize_error};
use nautilus_live::execution::failure::CommandFailure;

/// Redacts sensitive credential/token patterns from error text before logging or emitting events.
#[must_use]
pub fn sanitize_kite_error_message(message: &str) -> String {
    sanitize_error(message)
}

/// Formats a `kiteconnect::Error` with secret redaction.
#[must_use]
pub fn format_kite_error(err: &Error) -> String {
    sanitize_kite_error_message(&err.to_string())
}

/// Classifies a `kiteconnect::Error` from an order write endpoint into [`CommandFailure`].
///
/// Every `Error::InvalidInput` site in `kiteconnect` v1.0.2 is verified pre-send (input
/// validation, URL check, or header construction before `reqwest::RequestBuilder::send`).
/// Any ambiguous transport, timeout, decode, HTTP 5xx/429/408, or unexpected API error is
/// classified as [`CommandFailure::Ambiguous`] so a terminal rejection is never fabricated.
#[must_use]
pub fn classify_order_error(err: &Error) -> CommandFailure {
    match err {
        Error::InvalidInput(message) => {
            CommandFailure::not_sent(sanitize_kite_error_message(message))
        }
        Error::NoAccessToken => CommandFailure::not_sent("Kite access token is not set"),
        Error::InvalidUrl(source) => {
            CommandFailure::not_sent(sanitize_kite_error_message(&source.to_string()))
        }
        Error::Api(api) if api.is_session_expired() => CommandFailure::venue_rejected(format!(
            "Kite access token expired: {}",
            sanitize_kite_error_message(&api.message)
        )),
        Error::Api(api)
            if matches!(api.status, 400 | 403)
                && matches!(
                    api.kind,
                    ErrorKind::Order | ErrorKind::Input | ErrorKind::Permission | ErrorKind::User
                ) =>
        {
            CommandFailure::venue_rejected(format!(
                "{}: {}",
                api.kind,
                sanitize_kite_error_message(&api.message)
            ))
        }
        Error::Api(api) => CommandFailure::ambiguous(format!(
            "{} (HTTP {}): {}",
            api.kind,
            api.status,
            sanitize_kite_error_message(&api.message)
        )),
        Error::Transport(source) => {
            CommandFailure::ambiguous(sanitize_kite_error_message(&source.to_string()))
        }
        Error::Http { status, path } => {
            CommandFailure::ambiguous(format!("HTTP {status} from {path}"))
        }
        Error::Decode { path, source } => {
            CommandFailure::ambiguous(format!("Decode error from {path}: {source}"))
        }
        Error::Blocked { status, ray } => CommandFailure::ambiguous(format!(
            "Blocked (HTTP {status}, ray={})",
            ray.as_deref().unwrap_or("unknown")
        )),
        Error::WebSocket(source) => {
            CommandFailure::ambiguous(sanitize_kite_error_message(&source.to_string()))
        }
        _ => CommandFailure::ambiguous(format_kite_error(err)),
    }
}

#[cfg(test)]
mod tests {
    use kiteconnect::error::ApiError;
    use rstest::rstest;

    use super::*;

    #[rstest]
    fn test_classify_invalid_input_is_not_sent() {
        let failure = classify_order_error(&Error::InvalidInput("invalid header value"));
        assert_eq!(
            failure,
            CommandFailure::NotSent("invalid header value".to_string())
        );
    }

    #[rstest]
    fn test_classify_api_business_rejections() {
        for (kind, status) in [
            (ErrorKind::Order, 400),
            (ErrorKind::Input, 400),
            (ErrorKind::Permission, 403),
            (ErrorKind::User, 400),
        ] {
            let err = Error::Api(ApiError::new(kind, "Insufficient margin", status, None));
            assert!(
                matches!(classify_order_error(&err), CommandFailure::VenueRejected(_)),
                "expected VenueRejected for {err}"
            );
        }
    }

    #[rstest]
    fn test_classify_token_exception_is_session_expired_rejection() {
        let err = Error::Api(ApiError::new(
            ErrorKind::Token,
            "Incorrect api_key or access_token=s3cr3t",
            403,
            None,
        ));
        let CommandFailure::VenueRejected(reason) = classify_order_error(&err) else {
            panic!("expected VenueRejected");
        };
        assert!(reason.contains("Kite access token expired"), "{reason}");
        assert!(!reason.contains("s3cr3t"), "{reason}");
    }

    #[rstest]
    fn test_classify_ambiguous_errors() {
        let cases = vec![
            Error::Api(ApiError::new(ErrorKind::General, "boom", 500, None)),
            Error::Api(ApiError::new(ErrorKind::Network, "timeout", 504, None)),
            Error::Api(ApiError::new(ErrorKind::Data, "upstream", 502, None)),
            Error::Api(ApiError::new(ErrorKind::Order, "rate limited", 429, None)),
            Error::Api(ApiError::new(
                ErrorKind::Order,
                "gateway timeout",
                408,
                None,
            )),
            Error::Api(ApiError::new(ErrorKind::Order, "server error", 500, None)),
            Error::Http {
                status: 502,
                path: "/orders/regular".to_string(),
            },
            Error::Decode {
                path: "/orders/regular".to_string(),
                source: serde_json::from_str::<serde_json::Value>("{").unwrap_err(),
            },
            Error::Blocked {
                status: 403,
                ray: Some("abc".to_string()),
            },
            Error::Transport(Box::new(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "timed out",
            ))),
        ];

        for err in cases {
            assert!(
                matches!(classify_order_error(&err), CommandFailure::Ambiguous(_)),
                "expected Ambiguous for {err:?}"
            );
        }
    }
}
