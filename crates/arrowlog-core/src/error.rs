//! Core error and configuration types.

use arrowlog_types::InvalidRecord;
use thiserror::Error;

/// Errors returned by outbound ports (store / query executor / event sink).
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum PortError {
    /// The dependency is temporarily unavailable (retryable).
    #[error("dependency unavailable: {0}")]
    Unavailable(String),
    /// The dependency did not respond in time (retryable).
    #[error("dependency timed out: {0}")]
    Timeout(String),
    /// A non-retryable internal error.
    #[error("internal error: {0}")]
    Internal(String),
}

impl PortError {
    /// Returns `true` if retrying the operation may succeed.
    #[must_use]
    pub const fn is_retryable(&self) -> bool {
        matches!(self, Self::Unavailable(_) | Self::Timeout(_))
    }

    /// Stable machine-readable code.
    #[must_use]
    pub const fn code(&self) -> &'static str {
        match self {
            Self::Unavailable(_) => "unavailable",
            Self::Timeout(_) => "timeout",
            Self::Internal(_) => "internal",
        }
    }
}

/// The top-level error type surfaced by the engine and query service.
#[derive(Debug, Clone, PartialEq, Error)]
pub enum CoreError {
    /// A record failed domain validation.
    #[error("invalid record: {0}")]
    Invalid(#[from] InvalidRecord),
    /// A batch exceeded the configured maximum size.
    #[error("batch of {got} records exceeds maximum of {max}")]
    BatchTooLarge {
        /// Number of records submitted.
        got: usize,
        /// Configured maximum.
        max: usize,
    },
    /// The request was rejected by the rate limiter.
    #[error("request throttled by rate limiter")]
    Throttled,
    /// An outbound port failed.
    #[error("port error: {0}")]
    Port(#[from] PortError),
}

impl CoreError {
    /// Stable machine-readable code for the error.
    #[must_use]
    pub fn code(&self) -> &'static str {
        match self {
            Self::Invalid(e) => e.code(),
            Self::BatchTooLarge { .. } => "batch_too_large",
            Self::Throttled => "throttled",
            Self::Port(e) => e.code(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn port_retryability() {
        assert!(PortError::Unavailable("x".into()).is_retryable());
        assert!(PortError::Timeout("x".into()).is_retryable());
        assert!(!PortError::Internal("x".into()).is_retryable());
    }

    #[test]
    fn core_codes() {
        assert_eq!(CoreError::Throttled.code(), "throttled");
        assert_eq!(
            CoreError::BatchTooLarge { got: 9, max: 5 }.code(),
            "batch_too_large"
        );
        assert_eq!(
            CoreError::from(InvalidRecord::EmptyComponent).code(),
            "empty_component"
        );
        assert_eq!(
            CoreError::from(PortError::Timeout("t".into())).code(),
            "timeout"
        );
    }
}
