//! Feature maturity relative to a Kubernetes release.
//!
//! These are the `PreRelease` values from `k8s.io/component-base/featuregate`.
//! GA, deprecated, and pre-alpha features are omitted from feature-gate help.

use crate::version::Version;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PreRelease {
    PreAlpha,
    Alpha,
    Beta,
    Ga,
    Deprecated,
}

impl PreRelease {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::PreAlpha => "PRE-ALPHA",
            Self::Alpha => "ALPHA",
            Self::Beta => "BETA",
            Self::Ga => "",
            Self::Deprecated => "DEPRECATED",
        }
    }

    pub fn helps(self) -> bool {
        !matches!(self, Self::Ga | Self::Deprecated | Self::PreAlpha)
    }
}

impl std::fmt::Display for PreRelease {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// One stage of a feature at a given release.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FeatureStage {
    pub name: &'static str,
    pub default_on: bool,
    pub lock_to_default: bool,
    pub pre_release: PreRelease,
    pub version: Version,
    pub min_compatibility: Option<Version>,
}

impl FeatureStage {
    pub fn help(&self, include_compat: bool) -> String {
        if !self.pre_release.helps() {
            return String::new();
        }
        let mut text = format!(
            "{}=true|false ({} - default={})",
            self.name, self.pre_release, self.default_on
        );
        if include_compat {
            if let Some(min_compatibility) = &self.min_compatibility {
                text.push_str(&format!(
                    " if --min-compatibility-version>={min_compatibility}"
                ));
            }
        }
        text
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn help_hides_stable_and_shows_alpha_with_compat() {
        let alpha = FeatureStage {
            name: "WebTransportStreaming",
            default_on: false,
            lock_to_default: false,
            pre_release: PreRelease::Alpha,
            version: Version::major_minor(1, 38),
            min_compatibility: Some(Version::major_minor(1, 38)),
        };
        assert_eq!(
            alpha.help(true),
            "WebTransportStreaming=true|false (ALPHA - default=false) if --min-compatibility-version>=1.38"
        );
        assert!(alpha.help(false).ends_with("default=false)"));

        let ga = FeatureStage {
            pre_release: PreRelease::Ga,
            min_compatibility: None,
            ..alpha.clone()
        };
        assert_eq!(ga.help(true), "");
        assert_eq!(PreRelease::PreAlpha.as_str(), "PRE-ALPHA");
        assert_eq!(PreRelease::Beta.as_str(), "BETA");
        assert_eq!(PreRelease::Ga.as_str(), "");
        assert_eq!(PreRelease::Deprecated.as_str(), "DEPRECATED");
    }
}
