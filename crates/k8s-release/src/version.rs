//! Release version parsing and comparison.
//!
//! Behavior matches `k8s.io/apimachinery/pkg/util/version`: a semantic version
//! keeps pre-release and build metadata, and a generic version keeps only the
//! numeric fields (two or more). Build metadata does not affect ordering.

use std::fmt;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VersionError {
    message: String,
}

impl VersionError {
    pub(crate) fn from_message(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }

    fn new(message: impl Into<String>) -> Self {
        Self::from_message(message)
    }
}

impl fmt::Display for VersionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for VersionError {}

/// Opaque Kubernetes / semver version.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Version {
    components: Vec<u64>,
    semver: bool,
    pre_release: String,
    build_metadata: String,
}

impl Version {
    /// Version with only a major and minor component. Comparison ignores pre-release.
    pub fn major_minor(major: u64, minor: u64) -> Self {
        Self {
            components: vec![major, minor],
            semver: false,
            pre_release: String::new(),
            build_metadata: String::new(),
        }
    }

    pub fn major(&self) -> u64 {
        self.components[0]
    }

    pub fn minor(&self) -> u64 {
        self.components[1]
    }

    /// Patch, or 0 when the version has no patch component.
    pub fn patch(&self) -> u64 {
        self.components.get(2).copied().unwrap_or(0)
    }

    pub fn build_metadata(&self) -> &str {
        &self.build_metadata
    }

    pub fn pre_release(&self) -> &str {
        &self.pre_release
    }

    pub fn components(&self) -> &[u64] {
        &self.components
    }

    pub fn is_semver(&self) -> bool {
        self.semver
    }

    pub fn with_major(&self, major: u64) -> Self {
        let mut result = self.clone();
        result.components = vec![major, self.minor(), self.patch()];
        result
    }

    pub fn with_minor(&self, minor: u64) -> Self {
        let mut result = self.clone();
        result.components = vec![self.major(), minor, self.patch()];
        result
    }

    pub fn with_patch(&self, patch: u64) -> Self {
        let mut result = self.clone();
        result.components = vec![self.major(), self.minor(), patch];
        result
    }

    pub fn with_pre_release(&self, pre_release: &str) -> Self {
        if pre_release.is_empty() {
            return self.clone();
        }
        let mut result = self.clone();
        result.components = vec![self.major(), self.minor(), self.patch()];
        result.pre_release = pre_release.to_string();
        result
    }

    pub fn with_build_metadata(&self, build_metadata: &str) -> Self {
        let mut result = self.clone();
        result.components = vec![self.major(), self.minor(), self.patch()];
        result.build_metadata = build_metadata.to_string();
        result
    }

    /// Same major, minor shifted by `offset`, patch dropped.
    /// A negative offset that passes the current minor clamps to 0.
    pub fn offset_minor(&self, offset: i32) -> Self {
        let minor = if offset >= 0 {
            self.minor().wrapping_add(offset as u64)
        } else {
            self.minor().saturating_sub(offset.unsigned_abs() as u64)
        };
        Self::major_minor(self.major(), minor)
    }

    pub fn subtract_minor(&self, diff: u64) -> Self {
        self.offset_minor(-(diff.min(i32::MAX as u64) as i32))
    }

    pub fn add_minor(&self, diff: u64) -> Self {
        self.offset_minor(diff.min(i32::MAX as u64) as i32)
    }

    pub fn equal_to(&self, other: &Version) -> bool {
        self.compare_internal(other) == 0
    }

    pub fn at_least(&self, min: &Version) -> bool {
        self.compare_internal(min) != -1
    }

    pub fn less_than(&self, other: &Version) -> bool {
        self.compare_internal(other) == -1
    }

    pub fn greater_than(&self, other: &Version) -> bool {
        self.compare_internal(other) == 1
    }

    /// Compare with a version string parsed the same way this value was parsed.
    pub fn compare(&self, other: &str) -> Result<i32, VersionError> {
        let other = parse_mode(other, self.semver)?;
        Ok(self.compare_internal(&other))
    }

    fn compare_internal(&self, other: &Version) -> i32 {
        let v_len = self.components.len();
        let o_len = other.components.len();
        let shared = v_len.min(o_len);
        for i in 0..shared {
            if other.components[i] < self.components[i] {
                return 1;
            }
            if other.components[i] > self.components[i] {
                return -1;
            }
        }
        if o_len < v_len && !only_zeros(&self.components[o_len..]) {
            return 1;
        }
        if o_len > v_len && !only_zeros(&other.components[v_len..]) {
            return -1;
        }
        if !self.semver || !other.semver {
            return 0;
        }
        match (self.pre_release.is_empty(), other.pre_release.is_empty()) {
            (true, false) => return 1,
            (false, true) => return -1,
            (true, true) => return 0,
            (false, false) if self.pre_release == other.pre_release => return 0,
            _ => {}
        }
        let v_pr: Vec<&str> = self.pre_release.split('.').collect();
        let o_pr: Vec<&str> = other.pre_release.split('.').collect();
        let n = v_pr.len().min(o_pr.len());
        for i in 0..n {
            if let (Ok(v_num), Ok(o_num)) = (v_pr[i].parse::<u64>(), o_pr[i].parse::<u64>()) {
                if o_num < v_num {
                    return 1;
                }
                if o_num > v_num {
                    return -1;
                }
                continue;
            }
            if o_pr[i] < v_pr[i] {
                return 1;
            }
            if o_pr[i] > v_pr[i] {
                return -1;
            }
        }
        match v_pr.len().cmp(&o_pr.len()) {
            std::cmp::Ordering::Greater => 1,
            std::cmp::Ordering::Less => -1,
            std::cmp::Ordering::Equal => 0,
        }
    }
}

impl fmt::Display for Version {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (i, component) in self.components.iter().enumerate() {
            if i > 0 {
                write!(f, ".")?;
            }
            write!(f, "{component}")?;
        }
        if !self.pre_release.is_empty() {
            write!(f, "-{}", self.pre_release)?;
        }
        if !self.build_metadata.is_empty() {
            write!(f, "+{}", self.build_metadata)?;
        }
        Ok(())
    }
}

fn only_zeros(values: &[u64]) -> bool {
    values.iter().all(|value| *value == 0)
}

/// Parse a semantic version when possible, otherwise a generic version.
pub fn parse(input: &str) -> Result<Version, VersionError> {
    match parse_mode(input, true) {
        Ok(version) => Ok(version),
        Err(_) => parse_mode(input, false),
    }
}

pub fn must_parse(input: &str) -> Version {
    parse(input).unwrap_or_else(|err| panic!("{err}"))
}

pub fn parse_generic(input: &str) -> Result<Version, VersionError> {
    parse_mode(input, false)
}

pub fn must_parse_generic(input: &str) -> Version {
    parse_generic(input).unwrap_or_else(|err| panic!("{err}"))
}

pub fn parse_semantic(input: &str) -> Result<Version, VersionError> {
    parse_mode(input, true)
}

pub fn must_parse_semantic(input: &str) -> Version {
    parse_semantic(input).unwrap_or_else(|err| panic!("{err}"))
}

pub fn parse_major_minor(input: &str) -> Result<Version, VersionError> {
    let version = parse_generic(input)?;
    Ok(Version::major_minor(version.major(), version.minor()))
}

pub fn must_parse_major_minor(input: &str) -> Version {
    parse_major_minor(input).unwrap_or_else(|err| panic!("{err}"))
}

/// Highest `v1.x` version in the list. Versions above 1.x are ignored.
/// Unparseable entries are skipped when any v1.x version remains.
pub fn highest_supported_version(versions: &[&str]) -> Result<Version, VersionError> {
    if versions.is_empty() {
        return Err(VersionError::new("empty array for supported versions"));
    }
    let mut highest: Option<Version> = None;
    let mut parse_error: Option<VersionError> = None;
    for current in versions.iter().rev() {
        let parsed = match parse_generic(current) {
            Ok(version) => version,
            Err(err) => {
                parse_error = Some(err);
                continue;
            }
        };
        if parsed.major() > 1 {
            continue;
        }
        if highest
            .as_ref()
            .is_none_or(|current_highest| current_highest.less_than(&parsed))
        {
            highest = Some(parsed);
        }
    }
    let Some(highest) = highest else {
        return Err(VersionError::new(format!(
            "could not find a highest supported version from versions ({versions:?}) reported: {parse_error:?}"
        )));
    };
    if highest.major() != 1 {
        return Err(VersionError::new(format!(
            "highest supported version reported is {highest}, must be v1.x"
        )));
    }
    Ok(highest)
}

fn parse_mode(input: &str, semver: bool) -> Result<Version, VersionError> {
    let trimmed = input.trim();
    let rest = trimmed.strip_prefix('v').unwrap_or(trimmed);
    let (numeric, extra) = split_numeric(rest).map_err(|_| {
        VersionError::new(format!("could not parse {input:?} as version"))
    })?;
    let raw_components: Vec<&str> = numeric.split('.').collect();
    if (semver && raw_components.len() != 3) || (!semver && raw_components.len() < 2) {
        return Err(VersionError::new(format!("illegal version string {input:?}")));
    }
    let mut components = Vec::with_capacity(raw_components.len());
    for (index, component) in raw_components.iter().enumerate() {
        if (index == 0 || semver) && component.starts_with('0') && *component != "0" {
            return Err(VersionError::new(format!(
                "illegal zero-prefixed version component {component:?} in {input:?}"
            )));
        }
        let number: u64 = component.parse().map_err(|err| {
            VersionError::new(format!(
                "illegal non-numeric version component {component:?} in {input:?}: {err}"
            ))
        })?;
        components.push(number);
    }
    let mut version = Version {
        components,
        semver,
        pre_release: String::new(),
        build_metadata: String::new(),
    };
    if semver && !extra.is_empty() {
        let (pre_release, build_metadata) = parse_extra(extra).map_err(|_| {
            VersionError::new(format!(
                "could not parse pre-release/metadata ({extra}) in version {input:?}"
            ))
        })?;
        version.pre_release = pre_release;
        version.build_metadata = build_metadata;
    }
    Ok(version)
}

/// Longest `[0-9]+(?:\.[0-9]+)*` prefix. A dot that is not followed by a digit
/// stays in the extra, matching the apimachinery regular expression.
fn split_numeric(input: &str) -> Result<(&str, &str), ()> {
    let bytes = input.as_bytes();
    if bytes.is_empty() || !bytes[0].is_ascii_digit() {
        return Err(());
    }
    let mut index = 0;
    while index < bytes.len() && bytes[index].is_ascii_digit() {
        index += 1;
    }
    while index < bytes.len() && bytes[index] == b'.' {
        let next = index + 1;
        if next >= bytes.len() || !bytes[next].is_ascii_digit() {
            break;
        }
        index = next;
        while index < bytes.len() && bytes[index].is_ascii_digit() {
            index += 1;
        }
    }
    Ok((&input[..index], &input[index..]))
}

fn parse_extra(extra: &str) -> Result<(String, String), ()> {
    let extra = extra.trim_end();
    if extra.is_empty() {
        return Ok((String::new(), String::new()));
    }
    let mut rest = extra;
    let mut pre_release = String::new();
    if let Some(stripped) = rest.strip_prefix('-') {
        let (value, next) = parse_idents(stripped, true)?;
        pre_release = value;
        rest = next;
    }
    let mut build_metadata = String::new();
    if let Some(stripped) = rest.strip_prefix('+') {
        let (value, next) = parse_idents(stripped, false)?;
        build_metadata = value;
        rest = next;
    }
    if !rest.is_empty() || (pre_release.is_empty() && build_metadata.is_empty()) {
        return Err(());
    }
    Ok((pre_release, build_metadata))
}

fn parse_idents(input: &str, reject_numeric_leading_zero: bool) -> Result<(String, &str), ()> {
    if input.is_empty() {
        return Err(());
    }
    let mut idents = Vec::new();
    let mut rest = input;
    loop {
        let end = rest
            .find(|ch: char| !ch.is_ascii_alphanumeric() && ch != '-')
            .unwrap_or(rest.len());
        if end == 0 {
            return Err(());
        }
        let ident = &rest[..end];
        if reject_numeric_leading_zero
            && ident.bytes().all(|byte| byte.is_ascii_digit())
            && ident.starts_with('0')
            && ident != "0"
        {
            return Err(());
        }
        idents.push(ident);
        rest = &rest[end..];
        if let Some(stripped) = rest.strip_prefix('.') {
            rest = stripped;
            continue;
        }
        break;
    }
    Ok((idents.join("."), rest))
}

/// Major or minor rendered the way component-base does: `0` becomes empty.
pub fn itoa(value: u64) -> String {
    if value == 0 {
        String::new()
    } else {
        value.to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Item {
        version: &'static str,
        unparsed: &'static str,
        equals_prev: bool,
    }

    fn check(version: &Version, item: &Item, prev: Option<&Item>) {
        let rendered = version.to_string();
        if item.unparsed.is_empty() {
            assert_eq!(rendered, item.version, "round trip {}", item.version);
        } else {
            assert_eq!(rendered, item.unparsed, "unparse {}", item.version);
        }
        let Some(prev) = prev else {
            return;
        };
        if prev.version.is_empty() {
            return;
        }
        let cmp = version.compare(prev.version).expect("compare");
        let reverse = parse_mode(prev.version, version.semver)
            .expect("reparse")
            .compare(item.version)
            .expect("reverse");
        assert_ne!(cmp, -1, "{} < {}", item.version, prev.version);
        if item.equals_prev {
            assert_eq!(cmp, 0, "{} == {}", item.version, prev.version);
        } else {
            assert_ne!(cmp, 0, "{} != {}", item.version, prev.version);
        }
        assert_eq!(cmp, -reverse, "reverse {} {}", item.version, prev.version);
    }

    #[test]
    fn semantic_versions_increase_except_build_metadata() {
        let tests = [
            Item { version: "0.1.0", unparsed: "", equals_prev: false },
            Item { version: "1.0.0-0.3.7", unparsed: "", equals_prev: false },
            Item { version: "1.0.0-alpha", unparsed: "", equals_prev: false },
            Item { version: "1.0.0-alpha+001", unparsed: "", equals_prev: true },
            Item { version: "1.0.0-alpha.1", unparsed: "", equals_prev: false },
            Item { version: "1.0.0-alpha.beta", unparsed: "", equals_prev: false },
            Item { version: "1.0.0-beta", unparsed: "", equals_prev: false },
            Item { version: "1.0.0-beta+exp.sha.5114f85", unparsed: "", equals_prev: true },
            Item { version: "1.0.0-beta.2", unparsed: "", equals_prev: false },
            Item { version: "1.0.0-beta.11", unparsed: "", equals_prev: false },
            Item { version: "1.0.0-rc.1", unparsed: "", equals_prev: false },
            Item { version: "1.0.0-x.7.z.92", unparsed: "", equals_prev: false },
            Item { version: "1.0.0", unparsed: "", equals_prev: false },
            Item { version: "1.0.0+20130313144700", unparsed: "", equals_prev: true },
            Item { version: "1.8.0-alpha.3", unparsed: "", equals_prev: false },
            Item { version: "1.8.0-alpha.3.673+73326ef01d2d7c", unparsed: "", equals_prev: false },
            Item { version: "1.9.0", unparsed: "", equals_prev: false },
            Item { version: "1.10.0", unparsed: "", equals_prev: false },
            Item { version: "1.11.0", unparsed: "", equals_prev: false },
            Item { version: "2.0.0", unparsed: "", equals_prev: false },
            Item { version: "2.1.0", unparsed: "", equals_prev: false },
            Item { version: "2.1.1", unparsed: "", equals_prev: false },
            Item { version: "42.0.0", unparsed: "", equals_prev: false },
            Item { version: "   42.0.0", unparsed: "42.0.0", equals_prev: true },
            Item { version: "\t42.0.0  ", unparsed: "42.0.0", equals_prev: true },
            Item { version: "43.0.0-1", unparsed: "43.0.0-1", equals_prev: false },
            Item { version: "43.0.0-1  ", unparsed: "43.0.0-1", equals_prev: true },
            Item { version: "v43.0.0-1", unparsed: "43.0.0-1", equals_prev: true },
            Item { version: "  v43.0.0", unparsed: "43.0.0", equals_prev: false },
            Item { version: " 43.0.0 ", unparsed: "43.0.0", equals_prev: true },
        ];
        let mut prev: Option<&Item> = None;
        for item in &tests {
            let version = parse_semantic(item.version).unwrap_or_else(|err| {
                panic!("parse {}: {err}", item.version)
            });
            check(&version, item, prev);
            prev = Some(item);
        }
    }

    #[test]
    fn bad_semantic_versions_fail() {
        for version in [
            "1", "1.2", "1.2.3.4", ".2.3", "1..3", "1.2.", "", "..", "-1.2.3", "1.-2.3",
            "1.2.-3", "1a.2.3", "1.2a.3", "1.2.3a", "a1.2.3", "a.b.c", "1 .2.3", "1. 2.3",
            "01.2.3", "1.02.3", "1.2.03", "1.2.3-/", "1.2.3-", "1.2.3-.", "1.2.3-foo.",
            "1.2.3-.foo", "1.2.3-01", "1.2.3+/", "1.2.3+", "1.2.3+.", "1.2.3+foo.",
            "1.2.3+.foo", "v 1.2.3", "vv1.2.3",
        ] {
            assert!(parse_semantic(version).is_err(), "{version}");
        }
    }

    #[test]
    fn generic_versions_drop_non_numeric_tails() {
        let tests = [
            Item { version: "0.1.0", unparsed: "0.1.0", equals_prev: false },
            Item { version: "1.0.0-0.3.7", unparsed: "1.0.0", equals_prev: false },
            Item { version: "1.0.0-alpha", unparsed: "1.0.0", equals_prev: true },
            Item { version: "1.0.0-alpha+001", unparsed: "1.0.0", equals_prev: true },
            Item { version: "1.0.0-alpha.1", unparsed: "1.0.0", equals_prev: true },
            Item { version: "1.0.0-alpha.beta", unparsed: "1.0.0", equals_prev: true },
            Item { version: "1.0.0.beta", unparsed: "1.0.0", equals_prev: true },
            Item { version: "1.0.0-beta+exp.sha.5114f85", unparsed: "1.0.0", equals_prev: true },
            Item { version: "1.0.0.beta.2", unparsed: "1.0.0", equals_prev: true },
            Item { version: "1.0.0.beta.11", unparsed: "1.0.0", equals_prev: true },
            Item { version: "1.0.0.rc.1", unparsed: "1.0.0", equals_prev: true },
            Item { version: "1.0.0-x.7.z.92", unparsed: "1.0.0", equals_prev: true },
            Item { version: "1.0.0", unparsed: "1.0.0", equals_prev: true },
            Item { version: "1.0.0+20130313144700", unparsed: "1.0.0", equals_prev: true },
            Item { version: "1.2", unparsed: "1.2", equals_prev: false },
            Item { version: "1.2a.3", unparsed: "1.2", equals_prev: true },
            Item { version: "1.2.3", unparsed: "1.2.3", equals_prev: false },
            Item { version: "1.2.3.0", unparsed: "1.2.3.0", equals_prev: true },
            Item { version: "1.2.3a", unparsed: "1.2.3", equals_prev: true },
            Item { version: "1.2.3-foo.", unparsed: "1.2.3", equals_prev: true },
            Item { version: "1.2.3-.foo", unparsed: "1.2.3", equals_prev: true },
            Item { version: "1.2.3-01", unparsed: "1.2.3", equals_prev: true },
            Item { version: "1.2.3+", unparsed: "1.2.3", equals_prev: true },
            Item { version: "1.2.3+foo.", unparsed: "1.2.3", equals_prev: true },
            Item { version: "1.2.3+.foo", unparsed: "1.2.3", equals_prev: true },
            Item { version: "1.02.3", unparsed: "1.2.3", equals_prev: true },
            Item { version: "1.2.03", unparsed: "1.2.3", equals_prev: true },
            Item { version: "1.2.003", unparsed: "1.2.3", equals_prev: true },
            Item { version: "1.2.3.4", unparsed: "1.2.3.4", equals_prev: false },
            Item { version: "1.2.3.4b3", unparsed: "1.2.3.4", equals_prev: true },
            Item { version: "1.2.3.4.5", unparsed: "1.2.3.4.5", equals_prev: false },
            Item { version: "1.9.0", unparsed: "1.9.0", equals_prev: false },
            Item { version: "1.9.0.0.0.0.0.0", unparsed: "1.9.0.0.0.0.0.0", equals_prev: true },
            Item { version: "1.10.0", unparsed: "1.10.0", equals_prev: false },
            Item { version: "1.11.0", unparsed: "1.11.0", equals_prev: false },
            Item { version: "1.11.0.0.5", unparsed: "1.11.0.0.5", equals_prev: false },
            Item { version: "2.0.0", unparsed: "2.0.0", equals_prev: false },
            Item { version: "2.1.0", unparsed: "2.1.0", equals_prev: false },
            Item { version: "2.1.1", unparsed: "2.1.1", equals_prev: false },
            Item { version: "42.0.0", unparsed: "42.0.0", equals_prev: false },
            Item { version: "   42.0.0", unparsed: "42.0.0", equals_prev: true },
            Item { version: "\t42.0.0  ", unparsed: "42.0.0", equals_prev: true },
            Item { version: "42.0.0-1", unparsed: "42.0.0", equals_prev: true },
            Item { version: "42.0.0-1  ", unparsed: "42.0.0", equals_prev: true },
            Item { version: "v42.0.0-1", unparsed: "42.0.0", equals_prev: true },
            Item { version: "  v43.0.0", unparsed: "43.0.0", equals_prev: false },
            Item { version: " 43.0.0 ", unparsed: "43.0.0", equals_prev: true },
        ];
        let mut prev: Option<&Item> = None;
        for item in &tests {
            let version = parse_generic(item.version).unwrap_or_else(|err| {
                panic!("parse {}: {err}", item.version)
            });
            check(&version, item, prev);
            prev = Some(item);
        }
    }

    #[test]
    fn bad_generic_versions_fail() {
        for version in [
            "1", "01.2.3", "-1.2.3", "1.-2.3", ".2.3", "1..3", "1a.2.3", "a1.2.3", "1 .2.3",
            "1. 2.3", "1.bob", "bob", "v 1.2.3", "vv1.2.3", "", ".",
        ] {
            assert!(parse_generic(version).is_err(), "{version}");
        }
    }

    #[test]
    fn components_pre_release_and_build_metadata() {
        let semantic = parse_semantic("1.0.2-alpha+001").unwrap();
        assert_eq!(semantic.components(), &[1, 0, 2]);
        assert_eq!(semantic.pre_release(), "alpha");
        assert_eq!(semantic.build_metadata(), "001");
        assert_eq!(parse_generic("1.2").unwrap().components(), &[1, 2]);
        assert_eq!(parse_generic("1.2").unwrap().patch(), 0);
    }

    #[test]
    fn parse_prefers_semantic_then_generic() {
        let semantic = parse("1.0.2-beta+exp.sha.5114f85").unwrap();
        assert!(semantic.is_semver());
        assert_eq!(semantic.pre_release(), "beta");
        let generic = parse("1.2").unwrap();
        assert!(!generic.is_semver());
        assert_eq!(generic.components(), &[1, 2]);
        assert!(parse("a.b.c").is_err());
    }

    #[test]
    fn highest_supported_is_v1() {
        let cases: &[(&[&str], Option<&str>)] = &[
            (&["v1.0.0"], Some("1.0.0")),
            (&["0.3.0"], None),
            (&["1.0.0"], Some("1.0.0")),
            (&["0.2.0", "v1.2.3"], Some("1.2.3")),
            (&["v1.2.3", "v0.3.0", "2.0.1"], Some("1.2.3")),
            (&["4.9.12", "2.0.1"], None),
            (&["v1.2.3", "boo", "v0.3.0", "2.0.1"], Some("1.2.3")),
            (&[], None),
            (&["var", "boo", "foo"], None),
        ];
        for (versions, expected) in cases {
            let actual = highest_supported_version(versions);
            match expected {
                Some(expected) => {
                    let actual = actual.unwrap_or_else(|err| panic!("{versions:?}: {err}"));
                    assert_eq!(actual.compare(expected).unwrap(), 0, "{versions:?}");
                }
                None => assert!(actual.is_err(), "{versions:?}"),
            }
        }
    }

    #[test]
    fn offset_minor_clamps_and_drops_patch() {
        let cases = [
            ("1.0.2", -3, vec![1, 0]),
            ("1.3.2-alpha+001", -2, vec![1, 1]),
            ("1.3.2-alpha+001", -3, vec![1, 0]),
            ("1.20", -5, vec![1, 15]),
            ("1.20", 5, vec![1, 25]),
        ];
        for (version, diff, expected) in cases {
            let version = parse_generic(version).unwrap();
            assert_eq!(version.offset_minor(diff).components(), expected.as_slice());
        }
    }

    #[test]
    fn mutators_comparators_and_helpers() {
        let version = parse_semantic("1.2.3-alpha+build").unwrap();
        assert_eq!(version.with_major(9).components(), &[9, 2, 3]);
        assert_eq!(version.with_minor(8).components(), &[1, 8, 3]);
        assert_eq!(version.with_pre_release("").pre_release(), "alpha");
        assert_eq!(version.with_pre_release("beta").pre_release(), "beta");
        assert_eq!(version.with_build_metadata("meta").build_metadata(), "meta");
        assert_eq!(version.add_minor(2).components(), &[1, 4]);
        assert!(version.at_least(&parse_generic("1.2").unwrap()));
        assert!(!version.at_least(&parse_generic("1.3").unwrap()));

        let err = parse_semantic("not-a-version").unwrap_err();
        assert!(!err.to_string().is_empty());

        assert_eq!(must_parse_semantic("1.2.3").components(), &[1, 2, 3]);
        assert_eq!(parse_major_minor("v1.34.9").unwrap().components(), &[1, 34]);
        assert_eq!(must_parse_major_minor("1.38.0").components(), &[1, 38]);
        assert_eq!(itoa(0), "");
        assert_eq!(itoa(38), "38");

        // Equal-length pre-release idents exercise Ordering::Equal.
        let left = parse_semantic("1.0.0-rc.1").unwrap();
        assert_eq!(left.compare("1.0.0-rc.1").unwrap(), 0);
        // Longer pre-release list wins when shared idents match.
        assert_eq!(left.compare("1.0.0-rc").unwrap(), 1);
        // Numerically equal idents with different spellings still reach Equal.
        let mut padded = parse_semantic("1.0.0-1").unwrap();
        padded.pre_release = "01".to_string();
        let plain = parse_semantic("1.0.0-1").unwrap();
        assert!(padded.equal_to(&plain));

        // Force non-numeric component error path via oversized generic-looking input
        // that fails u64 parse — use a component that is digits-only but too large.
        assert!(parse_generic("1.999999999999999999999999999").is_err());

        // Empty extra after trim in parse_extra via semantic with trailing space only
        // after numeric (already covered) — call parse_extra through + with empty rest.
        assert_eq!(parse_extra("").unwrap(), (String::new(), String::new()));
    }
}
