//! Domain errors for ArrowLog record construction and validation.

use thiserror::Error;

/// Maximum length (in bytes) allowed for a timeline or component name.
pub const MAX_NAME_LEN: usize = 128;

/// Maximum size (in bytes) allowed for a single blob component payload.
pub const MAX_BLOB_LEN: usize = 8 * 1024 * 1024; // 8 MiB

/// Errors produced while validating a temporal log record or its parts.
///
/// Every variant carries a stable, machine-readable [`code`](InvalidRecord::code)
/// so callers (and the GraphQL layer) can branch on failures without matching
/// human-readable strings.
#[derive(Debug, Clone, PartialEq, Error)]
pub enum InvalidRecord {
    /// The entity path was empty.
    #[error("entity path must not be empty")]
    EmptyEntityPath,

    /// The entity path was malformed (must start with '/', no empty segments).
    #[error("entity path is malformed: {0}")]
    MalformedEntityPath(String),

    /// The timeline name was empty.
    #[error("timeline name must not be empty")]
    EmptyTimeline,

    /// A name (timeline or component) exceeded [`MAX_NAME_LEN`].
    #[error("name '{0}' exceeds maximum length of {MAX_NAME_LEN} bytes")]
    NameTooLong(String),

    /// The component name was empty.
    #[error("component name must not be empty")]
    EmptyComponent,

    /// A scalar value was NaN or infinite.
    #[error("scalar value must be finite, got {0}")]
    NonFiniteScalar(f64),

    /// A blob payload exceeded [`MAX_BLOB_LEN`].
    #[error("blob payload of {0} bytes exceeds maximum of {MAX_BLOB_LEN} bytes")]
    BlobTooLarge(usize),
}

impl InvalidRecord {
    /// Returns a stable, machine-readable error code.
    #[must_use]
    pub const fn code(&self) -> &'static str {
        match self {
            Self::EmptyEntityPath => "empty_entity_path",
            Self::MalformedEntityPath(_) => "malformed_entity_path",
            Self::EmptyTimeline => "empty_timeline",
            Self::NameTooLong(_) => "name_too_long",
            Self::EmptyComponent => "empty_component",
            Self::NonFiniteScalar(_) => "non_finite_scalar",
            Self::BlobTooLarge(_) => "blob_too_large",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn codes_are_stable() {
        assert_eq!(InvalidRecord::EmptyEntityPath.code(), "empty_entity_path");
        assert_eq!(InvalidRecord::EmptyTimeline.code(), "empty_timeline");
        assert_eq!(InvalidRecord::EmptyComponent.code(), "empty_component");
        assert_eq!(
            InvalidRecord::NonFiniteScalar(f64::NAN).code(),
            "non_finite_scalar"
        );
        assert_eq!(InvalidRecord::BlobTooLarge(9).code(), "blob_too_large");
        assert_eq!(
            InvalidRecord::MalformedEntityPath("x".into()).code(),
            "malformed_entity_path"
        );
        assert_eq!(
            InvalidRecord::NameTooLong("x".into()).code(),
            "name_too_long"
        );
    }

    #[test]
    fn display_is_human_readable() {
        assert!(InvalidRecord::EmptyEntityPath.to_string().contains("empty"));
    }
}
