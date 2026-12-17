use kafka_client_protocol_core::ProtocolError;
use std::fmt;
use std::ops::{RangeFrom, RangeInclusive};

/// Version range (supports the Kafka JSON format)
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VersionRange {
    /// Exact version, e.g. "0" or "3"
    Exact(i16),
    /// Range, e.g. "0-12" (inclusive on both ends)
    Range(RangeInclusive<i16>),
    /// From a version onward, e.g. "4+"
    From(RangeFrom<i16>),
    /// All versions
    All,
}

impl VersionRange {
    /// Parse a Kafka JSON format version-range string.
    ///
    /// Accepted forms are `"0"` (exact version), `"0-12"` (inclusive range),
    /// `"4+"` (from a version onward), and `"0+"` / `"none"` / `"all"` (all
    /// versions). Surrounding whitespace is ignored.
    ///
    /// Invalid input never panics: it falls back to [`VersionRange::All`]. Use
    /// [`VersionRange::try_parse`] when invalid input must be reported as an
    /// error.
    pub fn parse(s: &str) -> Self {
        Self::try_parse(s).unwrap_or(VersionRange::All)
    }

    /// Parse a Kafka JSON format version-range string, returning an error for
    /// malformed input.
    ///
    /// # Errors
    ///
    /// Returns [`ProtocolError::InvalidData`] when `s` is empty, when a version
    /// number is not a valid `i16`, when a range contains more than one `-`, or
    /// when a range's start is greater than its end.
    pub fn try_parse(s: &str) -> Result<Self, ProtocolError> {
        let s = s.trim();

        if s.is_empty() {
            return Err(ProtocolError::invalid_data("empty version range"));
        }

        if s == "0+" || s == "none" || s == "all" {
            return Ok(VersionRange::All);
        }

        if s.contains('-') {
            let parts: Vec<&str> = s.split('-').collect();
            if parts.len() == 2 {
                let start = parse_version(parts[0], s)?;
                let end = parse_version(parts[1], s)?;
                if start > end {
                    return Err(ProtocolError::invalid_data(format!(
                        "invalid version range {s:?}: start {start} is greater than end {end}"
                    )));
                }
                return Ok(VersionRange::Range(start..=end));
            }
            return Err(ProtocolError::invalid_data(format!(
                "invalid version range: {s:?}"
            )));
        }

        if s.ends_with('+') {
            let start = parse_version(s.trim_end_matches('+'), s)?;
            return Ok(VersionRange::From(start..));
        }

        Ok(VersionRange::Exact(parse_version(s, s)?))
    }

    /// Check whether a version is within the range
    pub fn contains(&self, version: i16) -> bool {
        match self {
            VersionRange::Exact(v) => version == *v,
            VersionRange::Range(range) => range.contains(&version),
            VersionRange::From(range) => version >= range.start,
            VersionRange::All => true,
        }
    }

    /// Get the minimum version
    pub fn min_version(&self) -> i16 {
        match self {
            VersionRange::Exact(v) => *v,
            VersionRange::Range(range) => *range.start(),
            VersionRange::From(range) => range.start,
            VersionRange::All => 0,
        }
    }

    /// Get the maximum version (if any)
    pub fn max_version(&self) -> Option<i16> {
        match self {
            VersionRange::Exact(v) => Some(*v),
            VersionRange::Range(range) => Some(*range.end()),
            VersionRange::From(_) => None,
            VersionRange::All => None,
        }
    }

    /// Intersect with another version range
    pub fn intersect(&self, other: &VersionRange) -> Option<VersionRange> {
        let min = self.min_version().max(other.min_version());

        let max = match (self.max_version(), other.max_version()) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (Some(a), None) => Some(a),
            (None, Some(b)) => Some(b),
            (None, None) => None,
        };

        match max {
            Some(max) if max >= min => Some(VersionRange::Range(min..=max)),
            None => Some(VersionRange::From(min..)),
            _ => None,
        }
    }
}

/// Parse one version number within the full range string `full`.
fn parse_version(part: &str, full: &str) -> Result<i16, ProtocolError> {
    part.parse::<i16>().map_err(|_| {
        ProtocolError::invalid_data(format!(
            "invalid version range {full:?}: {part:?} is not an i16"
        ))
    })
}

impl fmt::Display for VersionRange {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            VersionRange::Exact(v) => write!(f, "{}", v),
            VersionRange::Range(range) => write!(f, "{}-{}", range.start(), range.end()),
            VersionRange::From(range) => write!(f, "{}+", range.start),
            VersionRange::All => write!(f, "0+"),
        }
    }
}

/// Version range constants
pub mod versions {
    use super::VersionRange;

    /// All versions
    pub const ALL: VersionRange = VersionRange::All;

    /// Basic versions (v0-v2)
    pub const BASIC: VersionRange = VersionRange::Range(0..=2);

    /// Extended versions (v3-v8)
    pub const EXTENDED: VersionRange = VersionRange::Range(3..=8);

    /// Flexible-format versions (v9+)
    pub const FLEXIBLE: VersionRange = VersionRange::From(9..);

    /// Create a version range starting from the given version
    pub fn from(version: i16) -> VersionRange {
        VersionRange::From(version..)
    }

    /// Create an exact version
    pub fn exact(version: i16) -> VersionRange {
        VersionRange::Exact(version)
    }

    /// Create a version range
    pub fn range(start: i16, end: i16) -> VersionRange {
        VersionRange::Range(start..=end)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_exact() {
        assert_eq!(VersionRange::parse("3"), VersionRange::Exact(3));
    }

    #[test]
    fn test_parse_range() {
        assert_eq!(VersionRange::parse("0-12"), VersionRange::Range(0..=12));
    }

    #[test]
    fn test_parse_from() {
        assert_eq!(VersionRange::parse("4+"), VersionRange::From(4..));
    }

    #[test]
    fn test_parse_all_forms_and_whitespace() {
        assert_eq!(VersionRange::parse(" 0+ "), VersionRange::All);
        assert_eq!(VersionRange::parse("none"), VersionRange::All);
        assert_eq!(VersionRange::parse("all"), VersionRange::All);
        assert_eq!(VersionRange::parse(" 3 "), VersionRange::Exact(3));
        assert_eq!(VersionRange::parse(" 0-12 "), VersionRange::Range(0..=12));
    }

    #[test]
    fn test_try_parse_matches_parse_for_valid_input() {
        for (input, expected) in [
            ("3", VersionRange::Exact(3)),
            ("0-12", VersionRange::Range(0..=12)),
            ("4+", VersionRange::From(4..)),
            ("0+", VersionRange::All),
            ("none", VersionRange::All),
            ("all", VersionRange::All),
        ] {
            assert_eq!(VersionRange::try_parse(input).unwrap(), expected);
            assert_eq!(VersionRange::parse(input), expected);
        }
    }

    #[test]
    fn test_try_parse_rejects_malformed_input_without_panicking() {
        for input in ["", "   ", "abc", "1-2-3", "-", "0-x", "x+", "5-2", "4++x"] {
            let err = VersionRange::try_parse(input).unwrap_err();
            assert!(
                matches!(
                    err,
                    kafka_client_protocol_core::ProtocolError::InvalidData(_)
                ),
                "unexpected error for {input:?}: {err:?}"
            );
            // `parse` keeps a safe fallback instead of panicking on malformed input.
            assert_eq!(VersionRange::parse(input), VersionRange::All, "{input:?}");
        }
    }

    #[test]
    fn test_contains() {
        let range = VersionRange::Range(0..=5);
        assert!(range.contains(0));
        assert!(range.contains(5));
        assert!(!range.contains(6));
    }
}
