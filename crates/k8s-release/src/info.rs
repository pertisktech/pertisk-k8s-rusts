//! Binary release metadata.
//!
//! The Go sources stamp this with `-ldflags -X`. Here the git version is the
//! workspace version, which release CI sets from the tag. `set_dynamic_version`
//! may replace it only when major, minor, and patch stay the same.

use std::sync::RwLock;

use crate::version::{self, Version};

pub const DEFAULT_KUBE_BINARY_VERSION: &str = "1.38";
pub const DEFAULT_GIT_VERSION: &str = concat!("v", env!("CARGO_PKG_VERSION"));

static GIT_VERSION: RwLock<String> = RwLock::new(String::new());
static GIT_VERSION_INIT: std::sync::Once = std::sync::Once::new();

fn git_version_lock() -> &'static RwLock<String> {
    GIT_VERSION_INIT.call_once(|| {
        *GIT_VERSION.write().expect("git version lock") = DEFAULT_GIT_VERSION.to_string();
    });
    &GIT_VERSION
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Info {
    pub major: String,
    pub minor: String,
    pub emulation_major: String,
    pub emulation_minor: String,
    pub min_compatibility_major: String,
    pub min_compatibility_minor: String,
    pub git_version: String,
    pub git_commit: String,
    pub git_tree_state: String,
    pub build_date: String,
    pub compiler: String,
    pub platform: String,
}

impl Info {
    pub fn get() -> Self {
        Self {
            major: String::new(),
            minor: String::new(),
            emulation_major: String::new(),
            emulation_minor: String::new(),
            min_compatibility_major: String::new(),
            min_compatibility_minor: String::new(),
            git_version: git_version_lock()
                .read()
                .expect("git version lock")
                .clone(),
            git_commit: String::new(),
            git_tree_state: String::new(),
            build_date: "1970-01-01T00:00:00Z".to_string(),
            compiler: "rustc".to_string(),
            platform: format!("{}/{}", std::env::consts::OS, std::env::consts::ARCH),
        }
    }
}

impl std::fmt::Display for Info {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.git_version)
    }
}

pub fn set_dynamic_version(dynamic_version: &str) -> Result<(), version::VersionError> {
    validate_dynamic_version(dynamic_version, DEFAULT_GIT_VERSION)?;
    *git_version_lock().write().expect("git version lock") = dynamic_version.to_string();
    Ok(())
}

pub fn validate_dynamic_version(
    dynamic_version: &str,
    default_version: &str,
) -> Result<(), version::VersionError> {
    if dynamic_version.is_empty() {
        return Err(version::VersionError::from_message(
            "version must not be empty",
        ));
    }
    if dynamic_version == default_version {
        return Ok(());
    }
    let runtime = version::parse_semantic(dynamic_version)?;
    let default_parsed = if default_version == "v0.0.0-master+$Format:%H$" {
        version::parse_semantic("v0.0.0-master")?
    } else {
        version::parse_semantic(default_version)?
    };
    if runtime.major() != default_parsed.major()
        || runtime.minor() != default_parsed.minor()
        || runtime.patch() != default_parsed.patch()
    {
        return Err(version::VersionError::from_message(format!(
            "version {dynamic_version:?} must match major/minor/patch of default version {default_version:?}"
        )));
    }
    Ok(())
}

pub(crate) fn default_build_binary_version() -> Version {
    version::must_parse(&Info::get().git_version)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dynamic_version_must_keep_the_release_triple() {
        assert!(validate_dynamic_version("", DEFAULT_GIT_VERSION).is_err());
        assert!(validate_dynamic_version(DEFAULT_GIT_VERSION, DEFAULT_GIT_VERSION).is_ok());
        assert!(validate_dynamic_version(
            &format!("{DEFAULT_GIT_VERSION}-alpha.1"),
            DEFAULT_GIT_VERSION
        )
        .is_ok());
        assert!(validate_dynamic_version("v1.39.0", DEFAULT_GIT_VERSION).is_err());
        assert!(validate_dynamic_version(
            "v0.0.0-master+abc",
            "v0.0.0-master+$Format:%H$"
        )
        .is_ok());

        let info = Info::get();
        assert_eq!(info.to_string(), DEFAULT_GIT_VERSION);
        assert_eq!(
            default_build_binary_version().to_string(),
            env!("CARGO_PKG_VERSION")
        );
        set_dynamic_version(DEFAULT_GIT_VERSION).unwrap();
    }

}
