//! Kubernetes release identity.
//!
//! This crate ports the two Go packages every other component already depends on:
//! `k8s.io/apimachinery/pkg/util/version` and `k8s.io/component-base/compatibility`.
//! Feature maturity (`ALPHA`, `BETA`, `GA`) is the phase of a release, so it lives here too.

mod effective;
mod info;
mod lifecycle;
mod version;

pub use effective::EffectiveVersion;
pub use info::{
    set_dynamic_version, Info, DEFAULT_GIT_VERSION, DEFAULT_KUBE_BINARY_VERSION,
};
pub use lifecycle::{FeatureStage, PreRelease};
pub use version::{
    highest_supported_version, must_parse, must_parse_generic, must_parse_major_minor,
    must_parse_semantic, parse, parse_generic, parse_major_minor, parse_semantic, Version,
    VersionError,
};
