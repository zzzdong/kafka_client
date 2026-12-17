// src/version_range.rs
use proc_macro2::TokenStream;
use quote::quote;
use std::fmt;

/// Version range (supports the Kafka JSON format)
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VersionRange {
    /// Exact version, e.g. "0" or "3"
    Exact(i16),
    /// Closed interval, e.g. "0-12"
    Range(i16, i16),
    /// From a version onward, e.g. "3+"
    From(i16),
    /// All versions
    All,
}

impl VersionRange {
    /// Parse a version range from a string
    pub fn parse(s: &str) -> Self {
        let s = s.trim();

        // Empty string or "0+" means all versions
        if s.is_empty() || s == "0+" || s == "none" || s == "all" {
            return VersionRange::All;
        }

        // Version range "0-12"
        if let Some(idx) = s.find('-')
            && let (Ok(start), Ok(end)) = (s[..idx].parse::<i16>(), s[idx + 1..].parse::<i16>())
        {
            return VersionRange::Range(start, end);
        }

        // Open-ended version "3+"
        if let Some(stripped) = s.strip_suffix('+')
            && let Ok(start) = stripped.parse::<i16>()
        {
            return VersionRange::From(start);
        }

        // Single version
        if let Ok(v) = s.parse::<i16>() {
            return VersionRange::Exact(v);
        }

        VersionRange::All
    }

    /// Check whether a version is within the range
    #[allow(dead_code)]
    pub fn contains(&self, version: i16) -> bool {
        match self {
            VersionRange::Exact(v) => version == *v,
            VersionRange::Range(start, end) => (*start..=*end).contains(&version),
            VersionRange::From(start) => version >= *start,
            VersionRange::All => true,
        }
    }

    /// Get the minimum version
    pub fn min_version(&self) -> i16 {
        match self {
            VersionRange::Exact(v) => *v,
            VersionRange::Range(start, _) => *start,
            VersionRange::From(start) => *start,
            VersionRange::All => 0,
        }
    }

    /// Get the maximum version
    pub fn max_version(&self) -> Option<i16> {
        match self {
            VersionRange::Exact(v) => Some(*v),
            VersionRange::Range(_, end) => Some(*end),
            VersionRange::From(_) => None,
            VersionRange::All => None,
        }
    }

    /// Generate a version check expression
    pub fn as_check_expr(&self) -> TokenStream {
        match self {
            VersionRange::Exact(v) => quote! { version == #v },
            VersionRange::Range(start, end) => quote! { (#start..=#end).contains(&version) },
            VersionRange::From(start) => quote! { version >= #start },
            VersionRange::All => quote! { true },
        }
    }
}

impl fmt::Display for VersionRange {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            VersionRange::Exact(v) => write!(f, "{}", v),
            VersionRange::Range(s, e) => write!(f, "{}-{}", s, e),
            VersionRange::From(s) => write!(f, "{}+", s),
            VersionRange::All => write!(f, "0+"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_version_range() {
        assert_eq!(VersionRange::parse("0"), VersionRange::Exact(0));
        assert_eq!(VersionRange::parse("5"), VersionRange::Exact(5));
        assert_eq!(VersionRange::parse("0-12"), VersionRange::Range(0, 12));
        assert_eq!(VersionRange::parse("4+"), VersionRange::From(4));
        assert_eq!(VersionRange::parse("0+"), VersionRange::All);
        assert_eq!(VersionRange::parse(""), VersionRange::All);
        assert_eq!(VersionRange::parse("none"), VersionRange::All);
    }

    #[test]
    fn test_version_contains() {
        let range = VersionRange::Range(4, 8);
        assert!(!range.contains(3));
        assert!(range.contains(4));
        assert!(range.contains(6));
        assert!(range.contains(8));
        assert!(!range.contains(9));

        let from = VersionRange::From(4);
        assert!(!from.contains(3));
        assert!(from.contains(4));
        assert!(from.contains(100));

        let exact = VersionRange::Exact(5);
        assert!(!exact.contains(4));
        assert!(exact.contains(5));
    }
}
