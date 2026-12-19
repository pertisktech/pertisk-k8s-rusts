//! Drop kubeadm / stock-Kubernetes flags that these binaries do not implement.
//!
//! Static-pod manifests write flags such as `--authentication-kubeconfig=...`
//! and `--leader-elect=true`. Clap rejects unknown flags, so the process
//! crash-loops with "unexpected argument". Keep only the flags we parse.

/// Flags that take no value (bool switches).
const SWITCHES: &[&str] = &["once", "leader-elect", "help", "version"];
/// Flags that take a following value or `=value`.
const VALUES: &[&str] = &["kubeconfig", "sync-interval"];

/// Filter `std::env::args()` down to flags this tree understands.
/// Unknown `--flag` / `--flag=value` pairs from kubeadm manifests are dropped.
pub fn filter_component_args(args: impl IntoIterator<Item = String>) -> Vec<String> {
    let mut iter = args.into_iter();
    let mut out = Vec::new();
    if let Some(argv0) = iter.next() {
        out.push(argv0);
    }
    let rest: Vec<String> = iter.collect();
    let mut i = 0;
    while i < rest.len() {
        let arg = &rest[i];
        if arg == "-h" || arg == "-V" || arg == "version" {
            out.push(arg.clone());
            i += 1;
            continue;
        }
        if let Some(name) = long_name(arg) {
            let (flag, inline) = name;
            if SWITCHES.contains(&flag.as_str()) {
                // `--leader-elect=true` / `--leader-elect=false`
                if let Some(value) = inline {
                    if flag == "leader-elect" {
                        if is_truthy(&value) {
                            out.push("--leader-elect".into());
                        }
                    } else {
                        out.push(format!("--{flag}"));
                    }
                } else {
                    out.push(format!("--{flag}"));
                }
                i += 1;
                continue;
            }
            if VALUES.contains(&flag.as_str()) {
                if let Some(value) = inline {
                    out.push(format!("--{flag}={value}"));
                    i += 1;
                } else if i + 1 < rest.len() && !rest[i + 1].starts_with('-') {
                    out.push(format!("--{flag}"));
                    out.push(rest[i + 1].clone());
                    i += 2;
                } else {
                    out.push(format!("--{flag}"));
                    i += 1;
                }
                continue;
            }
            // Unknown long flag: drop it, and drop a following value if present.
            if inline.is_none() && i + 1 < rest.len() && !rest[i + 1].starts_with('-') {
                i += 2;
            } else {
                i += 1;
            }
            continue;
        }
        // Positional leftovers (should be rare) are kept so clap can report them.
        out.push(arg.clone());
        i += 1;
    }
    out
}

fn long_name(arg: &str) -> Option<(String, Option<String>)> {
    let rest = arg.strip_prefix("--")?;
    if rest.is_empty() {
        return None;
    }
    match rest.split_once('=') {
        Some((name, value)) => Some((name.to_string(), Some(value.to_string()))),
        None => Some((rest.to_string(), None)),
    }
}

fn is_truthy(value: &str) -> bool {
    matches!(
        value.to_ascii_lowercase().as_str(),
        "1" | "true" | "yes" | "on" | ""
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(list: &[&str]) -> Vec<String> {
        list.iter().map(|s| (*s).to_string()).collect()
    }

    #[test]
    fn drops_kubeadm_controller_flags_and_keeps_kubeconfig() {
        let filtered = filter_component_args(args(&[
            "kube-controller-manager",
            "--authentication-kubeconfig=/etc/kubernetes/controller-manager.conf",
            "--authorization-kubeconfig=/etc/kubernetes/controller-manager.conf",
            "--bind-address=127.0.0.1",
            "--kubeconfig=/etc/kubernetes/controller-manager.conf",
            "--leader-elect=true",
            "--use-service-account-credentials=true",
        ]));
        assert_eq!(
            filtered,
            args(&[
                "kube-controller-manager",
                "--kubeconfig=/etc/kubernetes/controller-manager.conf",
                "--leader-elect",
            ])
        );
    }

    #[test]
    fn drops_unknown_flag_with_separate_value() {
        let filtered = filter_component_args(args(&[
            "kube-scheduler",
            "--authentication-kubeconfig",
            "/etc/kubernetes/scheduler.conf",
            "--kubeconfig",
            "/etc/kubernetes/scheduler.conf",
            "--leader-elect=false",
        ]));
        assert_eq!(
            filtered,
            args(&[
                "kube-scheduler",
                "--kubeconfig",
                "/etc/kubernetes/scheduler.conf",
            ])
        );
    }
}
