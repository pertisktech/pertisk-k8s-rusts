use std::net::IpAddr;
use std::path::Path;

use rcgen::{
    BasicConstraints, Certificate, CertificateParams, DistinguishedName, DnType,
    ExtendedKeyUsagePurpose, IsCa, KeyPair, KeyUsagePurpose, SanType,
};
use sha2::{Digest, Sha256};
use time::OffsetDateTime;

use crate::layout::{both_exist, read_to_string, write_text, RunOptions};
use k8s_phase::PhaseError;

struct Issuer {
    cert: Certificate,
    key: KeyPair,
}

pub fn kubernetes_ca(options: &RunOptions) -> Result<(), PhaseError> {
    write_ca(options, "ca.crt", "ca.key", "kubernetes")
}

pub fn front_proxy_ca(options: &RunOptions) -> Result<(), PhaseError> {
    write_ca(options, "front-proxy-ca.crt", "front-proxy-ca.key", "front-proxy-ca")
}

pub fn etcd_ca(options: &RunOptions) -> Result<(), PhaseError> {
    write_ca(options, "etcd/ca.crt", "etcd/ca.key", "etcd-ca")
}

pub fn apiserver(options: &RunOptions) -> Result<(), PhaseError> {
    let mut names = vec![
        san_dns("kubernetes")?,
        san_dns("kubernetes.default")?,
        san_dns("kubernetes.default.svc")?,
        san_dns("kubernetes.default.svc.cluster.local")?,
        san_dns("localhost")?,
        san_dns(&options.node_name)?,
        san_ip("127.0.0.1")?,
        san_ip(&crate::layout::kubernetes_service_ip(&options.service_cidr))?,
    ];
    let mut extra = vec![options.advertise_address.clone(), options.api_server_host()];
    extra.extend(options.apiserver_cert_extra_sans.iter().cloned());
    let mut seen = std::collections::HashSet::new();
    for name in extra.iter().map(|n| n.trim()).filter(|n| !n.is_empty()) {
        if !seen.insert(name.to_string()) {
            continue;
        }
        if let Ok(ip) = name.parse::<IpAddr>() {
            if !names.contains(&SanType::IpAddress(ip)) {
                names.push(SanType::IpAddress(ip));
            }
        } else {
            names.push(san_dns(name)?);
        }
    }
    sign_leaf(
        options,
        "apiserver.crt",
        "apiserver.key",
        "ca.crt",
        "ca.key",
        "kube-apiserver",
        &[],
        &[ExtendedKeyUsagePurpose::ServerAuth],
        names,
    )
}

pub fn apiserver_kubelet_client(options: &RunOptions) -> Result<(), PhaseError> {
    sign_leaf(
        options,
        "apiserver-kubelet-client.crt",
        "apiserver-kubelet-client.key",
        "ca.crt",
        "ca.key",
        "kube-apiserver-kubelet-client",
        &["system:masters"],
        &[ExtendedKeyUsagePurpose::ClientAuth],
        Vec::new(),
    )
}

pub fn front_proxy_client(options: &RunOptions) -> Result<(), PhaseError> {
    sign_leaf(
        options,
        "front-proxy-client.crt",
        "front-proxy-client.key",
        "front-proxy-ca.crt",
        "front-proxy-ca.key",
        "front-proxy-client",
        &[],
        &[ExtendedKeyUsagePurpose::ClientAuth],
        Vec::new(),
    )
}

pub fn etcd_server(options: &RunOptions) -> Result<(), PhaseError> {
    sign_leaf(
        options,
        "etcd/server.crt",
        "etcd/server.key",
        "etcd/ca.crt",
        "etcd/ca.key",
        &options.node_name,
        &[],
        &[
            ExtendedKeyUsagePurpose::ServerAuth,
            ExtendedKeyUsagePurpose::ClientAuth,
        ],
        etcd_names(options)?,
    )
}

pub fn etcd_peer(options: &RunOptions) -> Result<(), PhaseError> {
    sign_leaf(
        options,
        "etcd/peer.crt",
        "etcd/peer.key",
        "etcd/ca.crt",
        "etcd/ca.key",
        &options.node_name,
        &[],
        &[
            ExtendedKeyUsagePurpose::ServerAuth,
            ExtendedKeyUsagePurpose::ClientAuth,
        ],
        etcd_names(options)?,
    )
}

pub fn etcd_healthcheck_client(options: &RunOptions) -> Result<(), PhaseError> {
    sign_leaf(
        options,
        "etcd/healthcheck-client.crt",
        "etcd/healthcheck-client.key",
        "etcd/ca.crt",
        "etcd/ca.key",
        "kube-etcd-healthcheck-client",
        &[],
        &[ExtendedKeyUsagePurpose::ClientAuth],
        Vec::new(),
    )
}

pub fn apiserver_etcd_client(options: &RunOptions) -> Result<(), PhaseError> {
    sign_leaf(
        options,
        "apiserver-etcd-client.crt",
        "apiserver-etcd-client.key",
        "etcd/ca.crt",
        "etcd/ca.key",
        "kube-apiserver-etcd-client",
        &[],
        &[ExtendedKeyUsagePurpose::ClientAuth],
        Vec::new(),
    )
}

pub fn service_account(options: &RunOptions) -> Result<(), PhaseError> {
    let key_path = options.pki("sa.key");
    let pub_path = options.pki("sa.pub");
    if both_exist(&key_path, &pub_path) {
        return Ok(());
    }
    let key = KeyPair::generate().map_err(pki_err)?;
    write_text(&key_path, &key.serialize_pem(), true)?;
    write_text(&pub_path, &key.public_key_pem(), false)?;
    Ok(())
}

pub fn client_pem(
    options: &RunOptions,
    common_name: &str,
    organizations: &[&str],
) -> Result<(String, String), PhaseError> {
    let key = KeyPair::generate().map_err(pki_err)?;
    let cert = signed_cert(
        options,
        "ca.crt",
        "ca.key",
        common_name,
        organizations,
        &[ExtendedKeyUsagePurpose::ClientAuth],
        Vec::new(),
        &key,
    )?;
    Ok((cert.pem(), key.serialize_pem()))
}

pub fn ca_cert_hash(options: &RunOptions) -> Result<String, PhaseError> {
    let pem = read_to_string(&options.pki("ca.crt"))?;
    certificate_hash(&pem)
}

pub fn certificate_hash(pem: &str) -> Result<String, PhaseError> {
    let der = pem_to_der(pem)?;
    let (_, cert) = x509_parser::parse_x509_certificate(&der)
        .map_err(|err| PhaseError::new(format!("parse certificate: {err}")))?;
    let digest = Sha256::digest(cert.tbs_certificate.subject_pki.raw);
    Ok(format!("sha256:{}", hex(&digest)))
}

fn write_ca(options: &RunOptions, cert_rel: &str, key_rel: &str, common_name: &str) -> Result<(), PhaseError> {
    let cert_path = options.pki(cert_rel);
    let key_path = options.pki(key_rel);
    if both_exist(&cert_path, &key_path) {
        return Ok(());
    }
    let key = KeyPair::generate().map_err(pki_err)?;
    let params = ca_params(common_name, 3650)?;
    let cert = params.self_signed(&key).map_err(pki_err)?;
    write_text(&cert_path, &cert.pem(), false)?;
    write_text(&key_path, &key.serialize_pem(), true)?;
    Ok(())
}

fn sign_leaf(
    options: &RunOptions,
    cert_rel: &str,
    key_rel: &str,
    ca_cert: &str,
    ca_key: &str,
    common_name: &str,
    organizations: &[&str],
    usages: &[ExtendedKeyUsagePurpose],
    names: Vec<SanType>,
) -> Result<(), PhaseError> {
    let cert_path = options.pki(cert_rel);
    let key_path = options.pki(key_rel);
    if both_exist(&cert_path, &key_path) {
        return Ok(());
    }
    let key = KeyPair::generate().map_err(pki_err)?;
    let cert = signed_cert(
        options,
        ca_cert,
        ca_key,
        common_name,
        organizations,
        usages,
        names,
        &key,
    )?;
    write_text(&cert_path, &cert.pem(), false)?;
    write_text(&key_path, &key.serialize_pem(), true)?;
    Ok(())
}

fn signed_cert(
    options: &RunOptions,
    ca_cert: &str,
    ca_key: &str,
    common_name: &str,
    organizations: &[&str],
    usages: &[ExtendedKeyUsagePurpose],
    names: Vec<SanType>,
    key: &KeyPair,
) -> Result<Certificate, PhaseError> {
    let issuer = load_issuer(&options.pki(ca_cert), &options.pki(ca_key))?;
    let mut distinguished = DistinguishedName::new();
    distinguished.push(DnType::CommonName, common_name);
    for organization in organizations {
        distinguished.push(DnType::OrganizationName, *organization);
    }
    let mut params = leaf_params(365)?;
    params.distinguished_name = distinguished;
    params.subject_alt_names = names;
    params.extended_key_usages = usages.to_vec();
    params
        .signed_by(key, &issuer.cert, &issuer.key)
        .map_err(pki_err)
}

fn load_issuer(cert_path: &Path, key_path: &Path) -> Result<Issuer, PhaseError> {
    let cert_pem = read_to_string(cert_path)?;
    let key_pem = read_to_string(key_path)?;
    let params = CertificateParams::from_ca_cert_pem(&cert_pem).map_err(pki_err)?;
    let key = KeyPair::from_pem(&key_pem).map_err(pki_err)?;
    let cert = params.self_signed(&key).map_err(pki_err)?;
    Ok(Issuer { cert, key })
}

fn ca_params(common_name: &str, days: i64) -> Result<CertificateParams, PhaseError> {
    let mut params = leaf_params(days)?;
    let mut distinguished = DistinguishedName::new();
    distinguished.push(DnType::CommonName, common_name);
    params.distinguished_name = distinguished;
    params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    params.key_usages = vec![
        KeyUsagePurpose::DigitalSignature,
        KeyUsagePurpose::KeyCertSign,
        KeyUsagePurpose::CrlSign,
    ];
    params.extended_key_usages.clear();
    Ok(params)
}

fn leaf_params(days: i64) -> Result<CertificateParams, PhaseError> {
    let mut params = CertificateParams::default();
    let now = OffsetDateTime::now_utc();
    params.not_before = now - time::Duration::minutes(5);
    params.not_after = now + time::Duration::days(days);
    params.key_usages = vec![
        KeyUsagePurpose::DigitalSignature,
        KeyUsagePurpose::KeyEncipherment,
    ];
    Ok(params)
}

fn etcd_names(options: &RunOptions) -> Result<Vec<SanType>, PhaseError> {
    let mut names = vec![
        san_dns(&options.node_name)?,
        san_dns("localhost")?,
        san_ip("127.0.0.1")?,
    ];
    if let Ok(ip) = options.advertise_address.parse::<IpAddr>() {
        names.push(SanType::IpAddress(ip));
    }
    Ok(names)
}

fn san_dns(name: &str) -> Result<SanType, PhaseError> {
    // rcgen accepts many odd labels; reject blanks and whitespace before conversion.
    if name.is_empty() || name.chars().any(char::is_whitespace) {
        return Err(PhaseError::new(format!("dns name {name}: invalid")));
    }
    Ok(SanType::DnsName(name.try_into().map_err(|err| {
        PhaseError::new(format!("dns name {name}: {err}"))
    })?))
}

fn san_ip(address: &str) -> Result<SanType, PhaseError> {
    let ip = address
        .parse()
        .map_err(|err| PhaseError::new(format!("ip {address}: {err}")))?;
    Ok(SanType::IpAddress(ip))
}

fn pem_to_der(pem: &str) -> Result<Vec<u8>, PhaseError> {
    let body: String = pem
        .lines()
        .filter(|line| !line.starts_with("-----"))
        .collect();
    base64::Engine::decode(
        &base64::engine::general_purpose::STANDARD,
        body.trim(),
    )
    .map_err(|err| PhaseError::new(format!("decode certificate: {err}")))
}

fn hex(bytes: &[u8]) -> String {
    const HEX: &[u8] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        out.push(HEX[(byte >> 4) as usize] as char);
        out.push(HEX[(byte & 0x0f) as usize] as char);
    }
    out
}

fn pki_err(err: impl std::fmt::Display) -> PhaseError {
    PhaseError::new(err.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::layout::RunOptions;

    fn scratch(label: &str) -> std::path::PathBuf {
        let root = std::env::temp_dir().join(format!(
            "k8s-kubeadm-pki-{label}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::remove_dir_all(&root);
        root
    }

    #[test]
    fn apiserver_accepts_hostname_advertise_address() {
        let root = scratch("host");
        let options = RunOptions {
            root: root.clone(),
            advertise_address: "control-plane.example".into(),
            ..RunOptions::default()
};
        kubernetes_ca(&options).unwrap();
        apiserver(&options).unwrap();
        assert!(options.pki("apiserver.crt").is_file());
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn apiserver_cert_names_endpoint_and_extra_sans() {
        let root = scratch("endpoint-sans");
        let options = RunOptions {
            root: root.clone(),
            advertise_address: "10.0.0.12".into(),
            control_plane_endpoint: "10.0.0.100:6443".into(),
            apiserver_cert_extra_sans: vec!["fd00::100".into(), "api.example".into(), "10.0.0.12".into()],
            ..RunOptions::default()
        };
        kubernetes_ca(&options).unwrap();
        apiserver(&options).unwrap();
        let pem = std::fs::read_to_string(options.pki("apiserver.crt")).unwrap();
        let der = rustls_pemfile_der(&pem);
        let (_, cert) = x509_parser::parse_x509_certificate(&der).unwrap();
        let san = cert.subject_alternative_name().unwrap().unwrap().value;
        let names: Vec<String> = san
            .general_names
            .iter()
            .map(|n| match n {
                x509_parser::extensions::GeneralName::IPAddress(b) if b.len() == 4 => {
                    IpAddr::from(<[u8; 4]>::try_from(*b).unwrap()).to_string()
                }
                x509_parser::extensions::GeneralName::IPAddress(b) => {
                    IpAddr::from(<[u8; 16]>::try_from(*b).unwrap()).to_string()
                }
                x509_parser::extensions::GeneralName::DNSName(d) => d.to_string(),
                other => format!("{other}"),
            })
            .collect();
        for want in ["10.0.0.12", "10.0.0.100", "fd00::100", "api.example"] {
            assert!(names.iter().any(|n| n == want), "{want} missing from {names:?}");
        }
        assert_eq!(names.iter().filter(|n| *n == "10.0.0.12").count(), 1, "{names:?}");
        let _ = std::fs::remove_dir_all(&root);
    }

    fn rustls_pemfile_der(pem: &str) -> Vec<u8> {
        let (_, parsed) = x509_parser::pem::parse_x509_pem(pem.as_bytes()).unwrap();
        parsed.contents
    }

    #[test]
    fn certificate_hash_rejects_bad_pem() {
        let err = certificate_hash("not a certificate").unwrap_err();
        assert!(
            err.to_string().contains("decode") || err.to_string().contains("parse"),
            "{err}"
        );
        let err = certificate_hash("-----BEGIN CERTIFICATE-----\n!!!!\n-----END CERTIFICATE-----\n")
            .unwrap_err();
        assert!(err.to_string().contains("decode"), "{err}");
        // Valid base64 that is not an X.509 certificate.
        let err = certificate_hash(
            "-----BEGIN CERTIFICATE-----\nAQIDBAUGBwg=\n-----END CERTIFICATE-----\n",
        )
        .unwrap_err();
        assert!(err.to_string().contains("parse"), "{err}");
    }

    #[test]
    fn san_helpers_reject_invalid_values() {
        let err = san_dns("").unwrap_err();
        assert!(err.to_string().contains("dns name"), "{err}");
        let err = san_dns("bad name").unwrap_err();
        assert!(err.to_string().contains("dns name"), "{err}");
        // Non-IA5 characters pass the whitespace check but fail DnsName conversion.
        let err = san_dns("caf\u{e9}").unwrap_err();
        assert!(err.to_string().contains("dns name"), "{err}");
        let err = san_ip("not-an-ip").unwrap_err();
        assert!(err.to_string().contains("ip"), "{err}");
    }

    #[test]
    fn signing_fails_with_corrupt_issuer_material() {
        let root = scratch("bad-ca");
        let options = RunOptions {
            root: root.clone(),
            ..RunOptions::default()
};
        write_text(&options.pki("ca.crt"), "not-a-cert\n", false).unwrap();
        write_text(&options.pki("ca.key"), "not-a-key\n", true).unwrap();
        let err = apiserver_kubelet_client(&options).unwrap_err();
        assert!(!err.to_string().is_empty(), "{err}");
        let _ = std::fs::remove_dir_all(&root);
    }
}
