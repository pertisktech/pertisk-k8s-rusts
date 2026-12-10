//! Effective version of a running component.
//!
//! Binary version is the release that was built. Emulation version is the
//! release whose APIs and feature defaults the process serves. Minimum
//! compatibility is the oldest peer this process still accepts.

use crate::info::{self, Info};
use crate::version::{self, Version, VersionError};

#[derive(Debug, Clone)]
pub struct EffectiveVersion {
    use_default_build_binary_version: bool,
    binary_version: Option<Version>,
    emulation_version: Option<Version>,
    min_compatibility_version: Option<Version>,
    emulation_version_floor: Version,
    min_compatibility_version_floor: Version,
}

impl EffectiveVersion {
    pub fn new(
        binary_version: Version,
        use_default_build_binary_version: bool,
        emulation_version_floor: Version,
        min_compatibility_version_floor: Version,
    ) -> Self {
        let compat = binary_version.subtract_minor(1);
        let mut effective = Self {
            use_default_build_binary_version,
            binary_version: Some(binary_version.clone()),
            emulation_version: None,
            min_compatibility_version: None,
            emulation_version_floor,
            min_compatibility_version_floor,
        };
        effective.set_emulation_version(&binary_version);
        effective.set_min_compatibility_version(&compat);
        effective
    }

    pub fn from_strings(
        binary_version: &str,
        emulation_floor: &str,
        min_compatibility_floor: &str,
    ) -> Result<Self, VersionError> {
        if binary_version.is_empty() {
            return Ok(Self {
                use_default_build_binary_version: false,
                binary_version: None,
                emulation_version: None,
                min_compatibility_version: None,
                emulation_version_floor: Version::major_minor(0, 0),
                min_compatibility_version_floor: Version::major_minor(0, 0),
            });
        }
        let binary = version::parse(binary_version)?;
        let emulation_floor = if emulation_floor.is_empty() {
            Version::major_minor(0, 0)
        } else {
            version::parse(emulation_floor)?
        };
        let min_floor = if min_compatibility_floor.is_empty() {
            Version::major_minor(0, 0)
        } else {
            version::parse(min_compatibility_floor)?
        };
        Ok(Self::new(binary, false, emulation_floor, min_floor))
    }

    pub fn binary_version(&self) -> Option<Version> {
        if self.use_default_build_binary_version {
            return Some(info::default_build_binary_version());
        }
        self.binary_version.clone()
    }

    pub fn emulation_version(&self) -> Option<&Version> {
        self.emulation_version.as_ref()
    }

    pub fn min_compatibility_version(&self) -> Option<&Version> {
        self.min_compatibility_version.as_ref()
    }

    pub fn set_emulation_version(&mut self, emulation_version: &Version) {
        let emulation = Version::major_minor(emulation_version.major(), emulation_version.minor());
        let mut min_compatibility =
            Version::major_minor(emulation.major(), emulation.minor()).subtract_minor(1);
        if min_compatibility.less_than(&self.min_compatibility_version_floor) {
            min_compatibility = Version::major_minor(
                self.min_compatibility_version_floor.major(),
                self.min_compatibility_version_floor.minor(),
            );
        }
        self.emulation_version = Some(emulation);
        self.min_compatibility_version = Some(min_compatibility);
    }

    pub fn set_min_compatibility_version(&mut self, min_compatibility_version: &Version) {
        self.min_compatibility_version = Some(Version::major_minor(
            min_compatibility_version.major(),
            min_compatibility_version.minor(),
        ));
    }

    pub fn equal_to(&self, other: &EffectiveVersion) -> bool {
        match (
            self.binary_version(),
            other.binary_version(),
            self.emulation_version(),
            other.emulation_version(),
            self.min_compatibility_version(),
            other.min_compatibility_version(),
        ) {
            (Some(a), Some(b), Some(c), Some(d), Some(e), Some(f)) => {
                a.equal_to(&b) && c.equal_to(d) && e.equal_to(f)
            }
            _ => false,
        }
    }

    pub fn validate(&self) -> Vec<String> {
        let Some(binary) = self.binary_version() else {
            return vec!["binary version is unset".to_string()];
        };
        let Some(emulation) = self.emulation_version() else {
            return vec!["emulation version is unset".to_string()];
        };
        let Some(min_compatibility) = self.min_compatibility_version() else {
            return vec!["min compatibility version is unset".to_string()];
        };
        let binary = binary.with_patch(0);
        let mut errors = Vec::new();
        if emulation.greater_than(&binary) || emulation.less_than(&self.emulation_version_floor) {
            errors.push(format!(
                "emulation version {emulation} is not between [{}, {binary}]",
                self.emulation_version_floor
            ));
        }
        if min_compatibility.greater_than(emulation)
            || min_compatibility.less_than(&self.min_compatibility_version_floor)
        {
            errors.push(format!(
                "minCompatibilityVersion version {min_compatibility} is not between [{}, {emulation}]",
                self.min_compatibility_version_floor
            ));
        }
        errors
    }

    pub fn allowed_emulation_version_range(&self) -> String {
        let Some(binary) = self.binary_version() else {
            return String::new();
        };
        let binary = Version::major_minor(binary.major(), binary.minor());
        let emulation = self
            .emulation_version()
            .map(|version| version.to_string())
            .unwrap_or_default();
        format!(
            "{}..{binary}(default:{emulation})",
            self.emulation_version_floor
        )
    }

    pub fn allowed_min_compatibility_version_range(&self) -> String {
        let Some(binary) = self.binary_version() else {
            return String::new();
        };
        let binary = Version::major_minor(binary.major(), binary.minor());
        let min_compatibility = self
            .min_compatibility_version()
            .map(|version| version.to_string())
            .unwrap_or_default();
        format!(
            "{}..{binary}(default:{min_compatibility})",
            self.min_compatibility_version_floor
        )
    }

    pub fn info(&self) -> Option<Info> {
        let binary = self.binary_version()?;
        let mut info = Info::get();
        info.major = version::itoa(binary.major());
        info.minor = version::itoa(binary.minor());
        if info.git_version.is_empty() {
            info.git_version = binary.to_string();
        }
        if let Some(emulation) = self.emulation_version() {
            info.emulation_major = version::itoa(emulation.major());
            info.emulation_minor = version::itoa(emulation.minor());
        }
        if let Some(min_compatibility) = self.min_compatibility_version() {
            info.min_compatibility_major = version::itoa(min_compatibility.major());
            info.min_compatibility_minor = version::itoa(min_compatibility.minor());
        }
        Some(info)
    }
}

impl std::fmt::Display for EffectiveVersion {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let render = |version: Option<&Version>| {
            version
                .map(|version| version.to_string())
                .unwrap_or_else(|| "<nil>".to_string())
        };
        write!(
            f,
            "{{BinaryVersion: {}, EmulationVersion: {}, MinCompatibilityVersion: {}}}",
            render(self.binary_version().as_ref()),
            render(self.emulation_version()),
            render(self.min_compatibility_version())
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn effective(binary: &str, emulation_floor: &str, min_floor: &str) -> EffectiveVersion {
        EffectiveVersion::from_strings(binary, emulation_floor, min_floor).unwrap()
    }

    #[test]
    fn validate_matches_component_base_ranges() {
        let cases = [
            ("v1.32.1", "v1.32.2", "v1.32.5", "", "", false),
            ("v1.32.2", "v1.33.0", "v1.31.0", "", "", true),
            ("v1.32.2", "v1.31.0", "v1.32.0", "", "", true),
            ("v1.32.1", "v1.31.0", "v1.30.0", "v1.31.0", "v1.30.0", false),
            ("v1.32.1", "v1.30.0", "v1.30.0", "v1.31.0", "v1.30.0", true),
            ("v1.32.1", "v1.31.0", "v1.29.0", "v1.31.0", "v1.30.0", true),
        ];
        for (binary, emulation, min_compatibility, emulation_floor, min_floor, expect_errors) in
            cases
        {
            let mut version = effective(binary, emulation_floor, min_floor);
            version.set_emulation_version(&version::must_parse_generic(emulation));
            version.set_min_compatibility_version(&version::must_parse_generic(min_compatibility));
            assert_eq!(
                !version.validate().is_empty(),
                expect_errors,
                "{binary} emu {emulation}"
            );
        }
    }

    #[test]
    fn set_emulation_version_defaults_min_compatibility_one_minor_back() {
        let mut version = effective("v1.34", "v1.31", "v1.31");
        version.set_emulation_version(&version::must_parse_generic("v1.32"));
        assert!(version.validate().is_empty());
        assert!(version
            .min_compatibility_version()
            .unwrap()
            .equal_to(&version::must_parse_generic("v1.31")));

        version.set_emulation_version(&version::must_parse_generic("v1.31"));
        assert!(version
            .min_compatibility_version()
            .unwrap()
            .equal_to(&version::must_parse_generic("v1.31")));
    }

    #[test]
    fn set_min_compatibility_does_not_move_emulation() {
        let mut version = effective("v1.34", "v1.31", "v1.30");
        let emulation = version::must_parse_generic("v1.32");
        version.set_emulation_version(&emulation);
        version.set_min_compatibility_version(&version::must_parse_generic("v1.30"));
        assert!(version.emulation_version().unwrap().equal_to(&Version::major_minor(1, 32)));
        assert!(version.validate().is_empty());
        version.set_emulation_version(&emulation);
        assert!(version
            .min_compatibility_version()
            .unwrap()
            .equal_to(&version::must_parse_generic("v1.31")));
    }
}
