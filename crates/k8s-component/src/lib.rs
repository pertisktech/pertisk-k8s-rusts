//! Identity shared by the native Kubernetes binaries.

use k8s_release::{EffectiveVersion, Info};
use k8s_transport::{transport_features, ComponentTransport, ApiTransport, DatastoreTransport, StreamTransport};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Component {
    KubeApiserver,
    KubeControllerManager,
    KubeScheduler,
    Kubelet,
    KubeProxy,
    Kubectl,
    Kubeadm,
}

impl Component {
    pub fn name(self) -> &'static str {
        match self {
            Self::KubeApiserver => "kube-apiserver",
            Self::KubeControllerManager => "kube-controller-manager",
            Self::KubeScheduler => "kube-scheduler",
            Self::Kubelet => "kubelet",
            Self::KubeProxy => "kube-proxy",
            Self::Kubectl => "kubectl",
            Self::Kubeadm => "kubeadm",
        }
    }

    pub fn summary(self) -> &'static str {
        match self {
            Self::KubeApiserver => "serves the Kubernetes API on HTTP/3 (optional TCP HTTPS) and proxies v5 channel / WebSocket exec to kubelet",
            Self::KubeControllerManager => "runs controllers against the HTTP/3 API",
            Self::KubeScheduler => "binds pods to nodes through the HTTP/3 API",
            Self::Kubelet => "runs pods and terminates HTTP/3 v5 channel exec, attach, log, and port-forward sessions",
            Self::KubeProxy => "programs service forwarding from EndpointSlice watches",
            Self::Kubectl => "talks HTTP/3 to the API and opens v5 channel streams for exec, attach, logs, and port-forward",
            Self::Kubeadm => "bootstraps a native control plane by running ordered phases",
        }
    }

    pub fn transport(self) -> ComponentTransport {
        let streams = match self {
            Self::KubeApiserver | Self::Kubelet | Self::Kubectl => StreamTransport::WebTransport,
            _ => StreamTransport::WebTransport,
        };
        ComponentTransport {
            api: ApiTransport::Http3,
            streams,
            terminates_streams: matches!(self, Self::Kubelet),
            datastore: matches!(self, Self::KubeApiserver | Self::Kubeadm).then_some(DatastoreTransport::EtcdGrpc),
        }
    }
}

pub fn effective_release() -> EffectiveVersion {
    EffectiveVersion::from_strings(k8s_release::DEFAULT_GIT_VERSION, "v1.37.0", "v1.36.0")
        .expect("built-in release parses")
}

pub fn version_text(component: Component) -> String {
    let info = Info::get();
    let release = effective_release();
    let mut lines = vec![
        format!("{} {}", component.name(), env!("CARGO_PKG_VERSION")),
        format!("gitVersion: {}", info.git_version),
        format!("compiler: {}", info.compiler),
        format!("platform: {}", info.platform),
        release.to_string(),
    ];
    append_release_errors(&mut lines, &release);
    lines.join("\n")
}

fn append_release_errors(lines: &mut Vec<String>, release: &EffectiveVersion) {
    let errors = release.validate();
    if !errors.is_empty() {
        lines.push(format!("release errors: {}", errors.join("; ")));
    }
}

pub fn status(component: Component) -> String {
    let transport = component.transport();
    let features = transport_features()
        .iter()
        .map(|feature| feature.help(false))
        .filter(|help| !help.is_empty())
        .collect::<Vec<_>>()
        .join("\n");
    format!(
        "{}\n{}\n\napi: {:?}\nstreams: {:?}\nterminates streams: {}\ndatastore: {:?}\n\n{features}\n\nThis binary is the native process entrypoint. It does not serve traffic yet.",
        version_text(component),
        component.summary(),
        transport.api,
        transport.streams,
        transport.terminates_streams,
        transport.datastore
    )
}

pub fn help(component: Component) -> String {
    format!(
        "Usage: {name} [--version | version | --help]\n\n{summary}\n",
        name = component.name(),
        summary = component.summary()
    )
}

/// Returns a process exit code.
pub fn dispatch(component: Component, args: impl IntoIterator<Item = String>) -> i32 {
    let mut args = args.into_iter();
    match args.next().as_deref() {
        None => {
            println!("{}", status(component));
            0
        }
        Some("--version") | Some("-V") | Some("version") => {
            println!("{}", version_text(component));
            0
        }
        Some("--help") | Some("-h") | Some("help") => {
            println!("{}", help(component));
            0
        }
        Some(other) => {
            eprintln!("{}: unknown argument {other}\n{}", component.name(), help(component));
            2
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn release_is_inside_the_compatibility_window() {
        assert!(effective_release().validate().is_empty(), "{}", effective_release());
    }

    #[test]
    fn kubelet_terminates_streams_and_apiserver_does_not() {
        assert!(Component::Kubelet.transport().terminates_streams);
        assert!(!Component::KubeApiserver.transport().terminates_streams);
        assert!(Component::KubeApiserver.transport().datastore.is_some());
        assert!(Component::Kubelet.transport().datastore.is_none());
    }

    #[test]
    fn all_components_have_names_summaries_and_dispatch_paths() {
        let all = [
            Component::KubeApiserver,
            Component::KubeControllerManager,
            Component::KubeScheduler,
            Component::Kubelet,
            Component::KubeProxy,
            Component::Kubectl,
            Component::Kubeadm,
        ];
        for component in all {
            assert!(!component.name().is_empty());
            assert!(!component.summary().is_empty());
            let _ = component.transport();
            assert!(version_text(component).contains(component.name()));
            assert!(status(component).contains(component.summary()));
            assert!(help(component).contains("Usage:"));
        }

        assert_eq!(dispatch(Component::Kubectl, std::iter::empty::<String>()), 0);
        assert_eq!(dispatch(Component::Kubectl, ["--version".into()]), 0);
        assert_eq!(dispatch(Component::Kubectl, ["-V".into()]), 0);
        assert_eq!(dispatch(Component::Kubectl, ["version".into()]), 0);
        assert_eq!(dispatch(Component::Kubectl, ["--help".into()]), 0);
        assert_eq!(dispatch(Component::Kubectl, ["-h".into()]), 0);
        assert_eq!(dispatch(Component::Kubectl, ["help".into()]), 0);
        let code = dispatch(Component::Kubectl, ["--bogus".into()]);
        assert_eq!(code, 2);
    }

    #[test]
    fn append_release_errors_when_validate_fails() {
        let broken = EffectiveVersion::from_strings("v1.38.0", "v1.40.0", "v1.40.0").expect("parses");
        let mut lines = Vec::new();
        append_release_errors(&mut lines, &broken);
        assert_eq!(lines.len(), 1);
        assert!(lines[0].starts_with("release errors:"));

        let mut ok_lines = Vec::new();
        append_release_errors(&mut ok_lines, &effective_release());
        assert!(ok_lines.is_empty());
    }
}
