//! A small Kubernetes API served over HTTP/3.
//!
//! `kube-apiserver` stores objects in memory. `kubelet` registers a node and
//! the static pods kubeadm wrote. `kubectl` reads and applies those objects.
//! This is the native API surface, not a proxy in front of the Go apiserver.

mod alias;
mod authz;
mod client;
mod compat_cli;
mod cri;
mod cron;
mod etcd;
mod exec;
mod forward;
mod gateway;
mod gateway_ws;
mod h3pool;
mod hpa;
mod images;
mod jsonpath;
pub mod ipam;
mod k8s_proto;
mod kubeconfig;
mod kubelet_node;
mod kubelet_sync;
mod kubectl;
pub mod kubectl_ops;
mod pod_logs;
mod reconcile;
mod runtime;
mod sa_token;
mod server;
mod store;
mod watch;
mod webhook;

pub use client::{set_request_timeout, set_server_override, Client};
pub use compat_cli::filter_component_args;
pub use kubeconfig::Kubeconfig;
pub use exec::{native_protocol as native_exec_protocol, ExecOutput};
pub use forward::program as program_service_forwarding;
pub use kubelet_sync::sync_once as kubelet_sync_once;
pub use kubelet_sync::sync_once_serving as kubelet_sync_serving;
pub use kubelet_sync::start_static_pods as kubelet_start_static_pods;
pub use kubelet_sync::set_max_pods as kubelet_set_max_pods;
pub use pod_logs::rotate_from_config as kubelet_rotate_logs;
pub use runtime::supervise as supervise_pods;
pub use alias::remove_all as remove_cluster_ip_aliases;
pub use reconcile::{
    acquire_or_renew_lease, leader_identity, controller_sync_once, mark_pods_running, proxy_sync_once,
    scheduler_sync_once, sync_controllers, sync_proxy, sync_scheduler, ProxyOptions,
};
pub use kubectl::{
    api_resources, api_versions, apply_file, auth_whoami, cluster_info, config_cmd, cordon_node,
    create_configmap, create_namespace, create_secret, debug_node_pod, delete, delete_file, describe,
    expose_resource, get, get_with_output, health, label_or_annotate, patch_resource,
    rollout_restart, rollout_status, run_pod, run_pod_manifest, scale, top, watch_get, RunOptions,
};
pub use gateway::{run as run_gateway, GatewayConfig};
pub use server::{
    config_from_root, kubelet_server_config, live_quic_connections, spawn_background,
    spawn_background_with_tcp, ExecRole, ServerConfig, ServerHandle,
};
pub use store::object_path;
pub use watch::WatchStream;

use std::fmt;

#[derive(Debug)]
pub enum ApiError {
    Message(String),
    Unreachable(String),
    Status { code: u16, body: String },
}

impl ApiError {
    pub fn message(err: impl fmt::Display) -> Self {
        Self::Message(err.to_string())
    }
}

impl fmt::Display for ApiError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Message(message) | Self::Unreachable(message) => f.write_str(message),
            Self::Status { code, body } => write!(f, "HTTP {code}: {body}"),
        }
    }
}

impl std::error::Error for ApiError {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn message_wraps_display() {
        let err = ApiError::message("boom");
        assert!(matches!(&err, ApiError::Message(text) if text == "boom"));
        assert_eq!(err.to_string(), "boom");
    }

    #[test]
    fn display_covers_each_variant() {
        assert_eq!(ApiError::Message("m".into()).to_string(), "m");
        assert_eq!(ApiError::Unreachable("u".into()).to_string(), "u");
        assert_eq!(
            ApiError::Status {
                code: 503,
                body: "busy".into()
            }
            .to_string(),
            "HTTP 503: busy"
        );
    }

    #[test]
    fn error_trait_is_implemented() {
        let err: Box<dyn std::error::Error> = Box::new(ApiError::message("x"));
        assert_eq!(err.to_string(), "x");
        assert!(err.source().is_none());
    }
}
