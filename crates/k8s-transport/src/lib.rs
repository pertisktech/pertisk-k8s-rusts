//! How native Kubernetes components talk to each other.
//!
//! Upstream kube-apiserver speaks HTTP/2. Exec, attach, and port-forward still
//! multiplex SPDY channels (`channel.k8s.io` through `v4.channel.k8s.io`) or a
//! WebSocket carrying `v5.channel.k8s.io`. Those share one TCP connection, so
//! one stalled stream blocks the others. That is the bug class behind
//! kubernetes/kubernetes#13394 and #13395.
//!
//! This tree does not put an HTTP/3 proxy in front of the Go apiserver.
//! `kube-apiserver` serves the Kubernetes API on HTTP/3. Watches are ordinary
//! long-lived HTTP/3 request streams. Exec, attach, logs, and port-forward are
//! WebTransport sessions on that same HTTP/3 connection: each stdin, stdout,
//! stderr, resize, error, and close channel is its own QUIC stream.
//!
//! etcd stays gRPC. This crate does not pretend the datastore speaks HTTP/3.

use k8s_release::{FeatureStage, PreRelease, Version};

/// ALPN for the native API listener.
pub const HTTP3_ALPN: &[u8] = b"h3";

/// `:protocol` value for a WebTransport extended CONNECT.
pub const WEBTRANSPORT_PROTOCOL: &str = "webtransport";

/// Native streaming subprotocol. Semantics match remotecommand v5, including close.
pub const REMOTE_COMMAND_V5: &str = "v5.channel.k8s.io";

/// Older SPDY subprotocols. A compatibility translator may offer them.
/// The native server does not speak them.
pub const LEGACY_SPDY_PROTOCOLS: &[&str] = &[
    "v4.channel.k8s.io",
    "v3.channel.k8s.io",
    "v2.channel.k8s.io",
    "channel.k8s.io",
];

pub const PORT_FORWARD_V1: &str = "portforward.k8s.io";

/// Feature gates for the transports this workspace is willing to serve.
pub fn transport_features() -> Vec<FeatureStage> {
    let version = Version::major_minor(1, 38);
    vec![
        FeatureStage {
            name: "Http3Api",
            default_on: true,
            lock_to_default: false,
            pre_release: PreRelease::Alpha,
            version: version.clone(),
            min_compatibility: Some(Version::major_minor(1, 38)),
        },
        FeatureStage {
            name: "WebTransportStreaming",
            default_on: true,
            lock_to_default: false,
            pre_release: PreRelease::Alpha,
            version,
            min_compatibility: Some(Version::major_minor(1, 38)),
        },
    ]
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ApiTransport {
    /// Native API, watches, and discovery.
    Http3,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamTransport {
    /// Native exec, attach, logs, and port-forward.
    WebTransport,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DatastoreTransport {
    /// Upstream etcd. Not part of the HTTP/3 migration.
    EtcdGrpc,
}

/// Remotecommand stream identifiers. The first three match the process fds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum CommandStream {
    StdIn = 0,
    StdOut = 1,
    StdErr = 2,
    Error = 3,
    Resize = 4,
    Close = 255,
}

impl CommandStream {
    pub fn id(self) -> u8 {
        self as u8
    }

    pub fn v5() -> &'static [CommandStream] {
        &[
            Self::StdIn,
            Self::StdOut,
            Self::StdErr,
            Self::Error,
            Self::Resize,
            Self::Close,
        ]
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamOp {
    Exec,
    Attach,
    PortForward,
    Log,
}

/// One interactive session opened by kubectl, proxied by kube-apiserver,
/// and terminated by kubelet.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionRequest {
    pub op: StreamOp,
    pub namespace: String,
    pub name: String,
    pub container: Option<String>,
    pub protocols: Vec<String>,
}

impl SessionRequest {
    pub fn path(&self) -> String {
        let base = format!("/api/v1/namespaces/{}/pods/{}", self.namespace, self.name);
        match self.op {
            StreamOp::Exec => format!("{base}/exec"),
            StreamOp::Attach => format!("{base}/attach"),
            StreamOp::PortForward => format!("{base}/portforward"),
            StreamOp::Log => format!("{base}/log"),
        }
    }

    /// Native peers only agree on v5. Legacy SPDY names are recognized and refused
    /// so a translator can explain the mismatch instead of guessing a channel layout.
    pub fn negotiate(&self) -> Result<&'static str, String> {
        if self.op == StreamOp::PortForward {
            if self.protocols.iter().any(|protocol| protocol == PORT_FORWARD_V1) {
                return Ok(PORT_FORWARD_V1);
            }
            return Err(format!(
                "port-forward requires {PORT_FORWARD_V1} over WebTransport"
            ));
        }
        if self.op == StreamOp::Log {
            return Ok(WEBTRANSPORT_PROTOCOL);
        }
        if self.protocols.iter().any(|protocol| protocol == REMOTE_COMMAND_V5) {
            return Ok(REMOTE_COMMAND_V5);
        }
        if self
            .protocols
            .iter()
            .any(|protocol| LEGACY_SPDY_PROTOCOLS.contains(&protocol.as_str()))
        {
            return Err(
                "SPDY remotecommand is not a native protocol; offer v5.channel.k8s.io over WebTransport"
                    .to_string(),
            );
        }
        Err("no supported WebTransport streaming protocol".to_string())
    }
}

/// Where a component connects. Kubelet terminates streams. The apiserver proxies them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ComponentTransport {
    pub api: ApiTransport,
    pub streams: StreamTransport,
    pub terminates_streams: bool,
    pub datastore: Option<DatastoreTransport>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exec_path_and_v5_negotiation() {
        let request = SessionRequest {
            op: StreamOp::Exec,
            namespace: "default".into(),
            name: "netshoot".into(),
            container: Some("netshoot".into()),
            protocols: vec![REMOTE_COMMAND_V5.into()],
        };
        assert_eq!(request.path(), "/api/v1/namespaces/default/pods/netshoot/exec");
        assert_eq!(request.negotiate().unwrap(), REMOTE_COMMAND_V5);
        assert_eq!(CommandStream::StdIn.id(), 0);
        assert_eq!(CommandStream::Close.id(), 255);
    }

    #[test]
    fn spdy_is_refused_and_port_forward_keeps_its_name() {
        let spdy = SessionRequest {
            op: StreamOp::Exec,
            namespace: "default".into(),
            name: "netshoot".into(),
            container: None,
            protocols: vec!["v4.channel.k8s.io".into()],
        };
        assert!(spdy.negotiate().unwrap_err().contains("SPDY"));

        let forward = SessionRequest {
            op: StreamOp::PortForward,
            namespace: "default".into(),
            name: "netshoot".into(),
            container: None,
            protocols: vec![PORT_FORWARD_V1.into()],
        };
        assert_eq!(forward.negotiate().unwrap(), PORT_FORWARD_V1);
    }

    #[test]
    fn transports_are_alpha_at_1_38() {
        let help = transport_features()
            .iter()
            .map(|feature| feature.help(false))
            .collect::<Vec<_>>();
        assert!(help.iter().all(|line| line.contains("ALPHA")));
    }

    #[test]
    fn command_stream_v5_and_all_stream_ops() {
        assert_eq!(
            CommandStream::v5(),
            &[
                CommandStream::StdIn,
                CommandStream::StdOut,
                CommandStream::StdErr,
                CommandStream::Error,
                CommandStream::Resize,
                CommandStream::Close,
            ]
        );

        let attach = SessionRequest {
            op: StreamOp::Attach,
            namespace: "kube-system".into(),
            name: "coredns".into(),
            container: None,
            protocols: vec![],
        };
        assert_eq!(attach.path(), "/api/v1/namespaces/kube-system/pods/coredns/attach");
        assert!(attach.negotiate().unwrap_err().contains("no supported"));

        let pf_missing = SessionRequest {
            op: StreamOp::PortForward,
            namespace: "default".into(),
            name: "web".into(),
            container: None,
            protocols: vec![],
        };
        assert_eq!(pf_missing.path(), "/api/v1/namespaces/default/pods/web/portforward");
        assert!(pf_missing.negotiate().unwrap_err().contains(PORT_FORWARD_V1));

        let log = SessionRequest {
            op: StreamOp::Log,
            namespace: "default".into(),
            name: "web".into(),
            container: None,
            protocols: vec![],
        };
        assert_eq!(log.path(), "/api/v1/namespaces/default/pods/web/log");
        assert_eq!(log.negotiate().unwrap(), WEBTRANSPORT_PROTOCOL);
    }
}
