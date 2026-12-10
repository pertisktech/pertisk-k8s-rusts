//! Composable kubeadm workflows.
//!
//! Port of `k8s.io/kubernetes/cmd/kubeadm/app/cmd/phases/workflow`. A workflow
//! is an ordered list of phases. Nested phases run immediately after their
//! parent. Cobra command binding is intentionally not part of this crate:
//! native kubeadm owns the CLI and calls [`Runner`] directly.

mod phase;
mod runner;

pub use phase::{clean_name, Phase, PhaseError, RunData};
pub use runner::{Runner, RunnerOptions};
