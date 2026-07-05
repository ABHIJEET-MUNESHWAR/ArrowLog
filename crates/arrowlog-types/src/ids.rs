//! Validated newtype identifiers for the temporal-log domain.
//!
//! These types push invariants to the type system: once you hold an
//! [`EntityPath`], [`Timeline`], or [`ComponentName`], it is guaranteed valid,
//! so downstream code never re-checks or handles a malformed identifier.

use std::fmt;

use serde::{Deserialize, Serialize};

use crate::error::{InvalidRecord, MAX_NAME_LEN};

/// A hierarchical entity path, e.g. `/world/camera/left`.
///
/// Mirrors Rerun's entity-path concept: a `/`-rooted, slash-separated address
/// for a logged object. Segments must be non-empty.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct EntityPath(String);

impl EntityPath {
    /// Parses and validates an entity path.
    ///
    /// # Errors
    /// Returns [`InvalidRecord::EmptyEntityPath`] if empty, or
    /// [`InvalidRecord::MalformedEntityPath`] if it does not start with `/`
    /// or contains an empty segment.
    pub fn parse(raw: impl Into<String>) -> Result<Self, InvalidRecord> {
        let raw = raw.into();
        if raw.is_empty() {
            return Err(InvalidRecord::EmptyEntityPath);
        }
        if !raw.starts_with('/') {
            return Err(InvalidRecord::MalformedEntityPath(format!(
                "'{raw}' must start with '/'"
            )));
        }
        // Root "/" is valid; otherwise every segment must be non-empty.
        if raw != "/" && raw.split('/').skip(1).any(str::is_empty) {
            return Err(InvalidRecord::MalformedEntityPath(format!(
                "'{raw}' contains an empty segment"
            )));
        }
        Ok(Self(raw))
    }

    /// Returns the path as a string slice.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Returns the depth (number of segments) of the path. Root is depth 0.
    #[must_use]
    pub fn depth(&self) -> usize {
        if self.0 == "/" {
            0
        } else {
            self.0.split('/').skip(1).count()
        }
    }
}

impl fmt::Display for EntityPath {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// A named time axis, e.g. `frame` (sequence) or `log_time` (nanoseconds).
///
/// Mirrors Rerun's timeline concept: a logged entity may exist on multiple
/// timelines simultaneously.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Timeline(String);

impl Timeline {
    /// Parses and validates a timeline name.
    ///
    /// # Errors
    /// Returns [`InvalidRecord::EmptyTimeline`] if empty or
    /// [`InvalidRecord::NameTooLong`] if it exceeds [`MAX_NAME_LEN`].
    pub fn parse(raw: impl Into<String>) -> Result<Self, InvalidRecord> {
        let raw = raw.into();
        if raw.is_empty() {
            return Err(InvalidRecord::EmptyTimeline);
        }
        if raw.len() > MAX_NAME_LEN {
            return Err(InvalidRecord::NameTooLong(raw));
        }
        Ok(Self(raw))
    }

    /// Returns the timeline name as a string slice.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for Timeline {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// A component (column) name, e.g. `position`, `temperature`, `image`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct ComponentName(String);

impl ComponentName {
    /// Parses and validates a component name.
    ///
    /// # Errors
    /// Returns [`InvalidRecord::EmptyComponent`] if empty or
    /// [`InvalidRecord::NameTooLong`] if it exceeds [`MAX_NAME_LEN`].
    pub fn parse(raw: impl Into<String>) -> Result<Self, InvalidRecord> {
        let raw = raw.into();
        if raw.is_empty() {
            return Err(InvalidRecord::EmptyComponent);
        }
        if raw.len() > MAX_NAME_LEN {
            return Err(InvalidRecord::NameTooLong(raw));
        }
        Ok(Self(raw))
    }

    /// Returns the component name as a string slice.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for ComponentName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// A point on a timeline. Interpreted per-timeline as either a sequence number
/// or nanoseconds since the Unix epoch; ArrowLog treats it as an opaque `i64`
/// ordering key so both sequence and temporal timelines share one code path.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct TimePoint(pub i64);

impl TimePoint {
    /// Returns the raw `i64` value.
    #[must_use]
    pub const fn value(self) -> i64 {
        self.0
    }
}

impl fmt::Display for TimePoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn entity_path_valid() {
        let p = EntityPath::parse("/world/camera/left").unwrap();
        assert_eq!(p.as_str(), "/world/camera/left");
        assert_eq!(p.depth(), 3);
    }

    #[test]
    fn entity_root_is_valid_depth_zero() {
        let p = EntityPath::parse("/").unwrap();
        assert_eq!(p.depth(), 0);
    }

    #[test]
    fn entity_path_rejects_empty_and_malformed() {
        assert_eq!(EntityPath::parse(""), Err(InvalidRecord::EmptyEntityPath));
        assert!(matches!(
            EntityPath::parse("world"),
            Err(InvalidRecord::MalformedEntityPath(_))
        ));
        assert!(matches!(
            EntityPath::parse("/world//camera"),
            Err(InvalidRecord::MalformedEntityPath(_))
        ));
    }

    #[test]
    fn timeline_valid_and_invalid() {
        assert_eq!(Timeline::parse("frame").unwrap().as_str(), "frame");
        assert_eq!(Timeline::parse(""), Err(InvalidRecord::EmptyTimeline));
        let long = "x".repeat(MAX_NAME_LEN + 1);
        assert!(matches!(
            Timeline::parse(long),
            Err(InvalidRecord::NameTooLong(_))
        ));
    }

    #[test]
    fn component_valid_and_invalid() {
        assert_eq!(
            ComponentName::parse("position").unwrap().as_str(),
            "position"
        );
        assert_eq!(ComponentName::parse(""), Err(InvalidRecord::EmptyComponent));
        let long = "x".repeat(MAX_NAME_LEN + 1);
        assert!(matches!(
            ComponentName::parse(long),
            Err(InvalidRecord::NameTooLong(_))
        ));
    }

    #[test]
    fn time_point_roundtrips() {
        let t = TimePoint(42);
        assert_eq!(t.value(), 42);
        assert_eq!(t.to_string(), "42");
    }

    #[test]
    fn display_impls() {
        assert_eq!(EntityPath::parse("/a").unwrap().to_string(), "/a");
        assert_eq!(Timeline::parse("t").unwrap().to_string(), "t");
        assert_eq!(ComponentName::parse("c").unwrap().to_string(), "c");
    }
}
