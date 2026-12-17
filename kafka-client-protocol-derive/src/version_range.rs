// src/version_range.rs
use proc_macro2::Span;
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
    /// Parse a version range from a Kafka-style version string.
    ///
    /// Accepted forms (surrounding whitespace ignored):
    /// - `""`, `"none"`, `"all"` or `"0+"` — all versions;
    /// - `"N"` — exactly version `N`;
    /// - `"N-M"` — the inclusive range `N..=M` (requires `N <= M`);
    /// - `"N+"` — every version from `N` onward.
    ///
    /// Malformed input is an error instead of silently falling back to "all
    /// versions": non-numeric digits, empty segments (`"-1"`, `"1-"`),
    /// multiple separators (`"1-2-3"`, `"1--2"`), a start greater than the
    /// end (`"9-2"`), negative numbers and values outside `i16`.
    pub fn try_parse(s: &str) -> syn::Result<Self> {
        let s = s.trim();

        // Empty string, "none", "all" and "0+" all mean every version.
        if s.is_empty() || s == "0+" || s == "none" || s == "all" {
            return Ok(VersionRange::All);
        }

        // Closed range "0-12". A '-' can only appear as the single separator:
        // negative versions and repeated separators are rejected.
        if s.contains('-') {
            let parts: Vec<&str> = s.split('-').collect();
            if parts.len() != 2 {
                return Err(version_error(format!(
                    "invalid version range {s:?}: expected a single `start-end` separator"
                )));
            }
            let start = parse_version_component(parts[0], s)?;
            let end = parse_version_component(parts[1], s)?;
            if start > end {
                return Err(version_error(format!(
                    "invalid version range {s:?}: start {start} is greater than end {end}"
                )));
            }
            return Ok(VersionRange::Range(start, end));
        }

        // Open-ended version "3+".
        if let Some(stripped) = s.strip_suffix('+') {
            let start = parse_version_component(stripped, s)?;
            return Ok(VersionRange::From(start));
        }

        // Single version.
        Ok(VersionRange::Exact(parse_version_component(s, s)?))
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

fn version_error(message: impl Into<String>) -> syn::Error {
    syn::Error::new(Span::call_site(), message.into())
}

/// Parse one non-negative version number (`0..=i16::MAX`) inside `whole`.
fn parse_version_component(part: &str, whole: &str) -> syn::Result<i16> {
    if part.is_empty() {
        return Err(version_error(format!(
            "invalid version range {whole:?}: empty version segment"
        )));
    }
    if !part.bytes().all(|b| b.is_ascii_digit()) {
        return Err(version_error(format!(
            "invalid version range {whole:?}: version {part:?} is not a non-negative integer"
        )));
    }
    part.parse::<i16>().map_err(|_| {
        version_error(format!(
            "invalid version range {whole:?}: version {part:?} is out of range (0..=32767)"
        ))
    })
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

    fn parse(s: &str) -> VersionRange {
        VersionRange::try_parse(s).unwrap_or_else(|e| panic!("{s:?} must parse: {e}"))
    }

    #[test]
    fn test_parse_version_range() {
        assert_eq!(parse("0"), VersionRange::Exact(0));
        assert_eq!(parse("5"), VersionRange::Exact(5));
        assert_eq!(parse(" 5 "), VersionRange::Exact(5));
        assert_eq!(parse("0-12"), VersionRange::Range(0, 12));
        assert_eq!(parse("0-0"), VersionRange::Range(0, 0));
        assert_eq!(parse("4+"), VersionRange::From(4));
        assert_eq!(parse("0+"), VersionRange::All);
        assert_eq!(parse(""), VersionRange::All);
        assert_eq!(parse("  "), VersionRange::All);
        assert_eq!(parse("none"), VersionRange::All);
        assert_eq!(parse("all"), VersionRange::All);
        assert_eq!(parse("32767"), VersionRange::Exact(i16::MAX));
        assert_eq!(parse("32767+"), VersionRange::From(i16::MAX));
    }

    #[test]
    fn malformed_version_ranges_are_rejected() {
        // Never silently fall back to "all versions": every one of these would
        // otherwise make a field apply to versions it does not support.
        for bad in [
            "2-9x",    // trailing junk
            "x2-9",    // leading junk
            "abc",     // not a number
            "1-2-3",   // multiple '-'
            "1--2",    // negative end
            "-1",      // negative exact / empty start
            "1-",      // empty end
            "0-",      // empty end
            "-0",      // empty start
            "+",       // empty open range
            "0++",     // repeated '+'
            "1+-2",    // '-' inside an open range
            "9-2",     // start > end
            "5-4",     // start > end
            "32768",   // out of i16 range
            "0-32768", // out of i16 range
            "1e2",     // not a plain integer
            "1.0",     // not an integer
            "1 2",     // embedded whitespace
            "1 - 2",   // spaces inside a range
            "ALL",     // only lowercase keywords are accepted
        ] {
            assert!(
                VersionRange::try_parse(bad).is_err(),
                "{bad:?} must be rejected instead of falling back to all versions"
            );
        }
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
