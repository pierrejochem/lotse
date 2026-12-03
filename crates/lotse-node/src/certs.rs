//! `lotse certs`: a CA for the cluster and a certificate for each node,
//! written where the cluster file's `[tls]` section says, and client
//! certificates for principals (ADR 0047). For small setups; larger ones
//! bring certificates from their own PKI to the same paths.
//!
//! The CA key lives next to the CA certificate (`ca.pem` → `ca.key`); keep
//! it off the nodes once they have their certificates. An existing CA and
//! existing node certificates are kept, so the command can run again after
//! a node is added.
//!
//! Certificates are valid for [`LEAF_DAYS`] unless asked otherwise, the CA
//! for [`CA_DAYS`] (ADR 0060). To renew a node's certificate, remove it and
//! its key and run the command again; the node picks up the new files while
//! running. `--revoke` adds a certificate to the revocation list `[tls] crl`
//! names, which goes to every node like the CA.

use std::path::{Path, PathBuf};

use rcgen::PublicKeyData as _;
use rcgen::{
    BasicConstraints, CertificateParams, CertificateRevocationListParams, DnType, ExtendedKeyUsagePurpose, IsCa,
    KeyIdMethod, KeyPair, KeyUsagePurpose, RevokedCertParams, SanType, SerialNumber,
};
use sha2::{Digest, Sha256};
use time::{Duration, OffsetDateTime};

use crate::config::{ClusterFile, host_of};

/// What went wrong making certificates.
#[derive(Debug, thiserror::Error)]
pub enum CertError {
    /// The cluster file uses no TLS.
    #[error("[tls] names no certificate paths; there is nothing to make")]
    NoTls,
    /// A file could not be read or written.
    #[error("{path}: {source}")]
    Io {
        /// The file.
        path: String,
        /// Why.
        source: std::io::Error,
    },
    /// A certificate or key could not be read or made.
    #[error("{what}: {detail}")]
    Cert {
        /// Which one.
        what: String,
        /// Why.
        detail: String,
    },
    /// Making a client certificate needs the CA, made first.
    #[error("{0} is missing: run `lotse certs --config <file>` first")]
    NoCa(String),
    /// Revoking needs `[tls] crl`.
    #[error("[tls] names no crl file; add `crl = \"<path>\"` to say where the revocation list goes")]
    NoCrl,
    /// A certificate to revoke that this cluster's CA did not issue.
    #[error("{0} was not issued by the cluster's CA")]
    NotOurs(String),
    /// A signing request that this command will not sign.
    #[error("the signing request is refused: {0}")]
    BadRequest(String),
    /// `--renewal-ca` needs `[tls] renewal_ca`.
    #[error("[tls] names no renewal_ca; add `renewal_ca = \"<path>\"` to say where the renewal CA goes")]
    NoRenewalCa,
    /// A principal name that would not make a file name.
    #[error("{0:?} is not a principal name this command takes: letters, digits, `.`, `_`, `-` and `@` only")]
    BadName(String),
}

/// What the command did with one file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Outcome {
    /// Written now.
    Wrote(PathBuf),
    /// There already; left as it was.
    Kept(PathBuf),
}

/// How long a node or client certificate is valid unless asked otherwise.
pub const LEAF_DAYS: u32 = 365;

/// How long a CA made by this command is valid.
pub const CA_DAYS: u32 = 3650;

/// How long a revocation list says it is good for. Nodes do not refuse an
/// older list (rustls does not by default), so this is for other readers.
const CRL_DAYS: i64 = 3650;

/// What `revoke` did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Revoked {
    /// The certificate's serial number, hex.
    pub serial: String,
    /// Whether the list named it already.
    pub already: bool,
    /// The list written.
    pub crl: PathBuf,
}

struct Ca {
    /// The CA as rcgen signs with it: its name, usages and key.
    issuer: rcgen::Issuer<'static, KeyPair>,
}

impl Ca {
    fn issuer(&self) -> &rcgen::Issuer<'static, KeyPair> {
        &self.issuer
    }
}

/// The CA key's path: the CA certificate's, with `.key`.
pub fn ca_key_path(ca: &Path) -> PathBuf {
    ca.with_extension("key")
}

/// Makes the CA (unless there is one) and every node's certificate and key
/// (unless there are), at the paths of the file's `[tls]` section.
/// Certificates made now are valid for `days`. If `[tls]` names a revocation
/// list that does not exist yet, an empty one is written, so nodes start.
pub fn node_certs(file: &ClusterFile, days: u32) -> Result<Vec<Outcome>, CertError> {
    let ca_path = PathBuf::from(file.tls.ca.as_deref().ok_or(CertError::NoTls)?);
    let mut out = Vec::new();
    let ca = load_or_make_ca(&ca_path, &mut out)?;
    if let Some(crl) = file.crl_path() {
        if crl.exists() {
            out.push(Outcome::Kept(crl));
        } else {
            write(&crl, &revocation_list(&ca, Vec::new(), 1)?, false)?;
            out.push(Outcome::Wrote(crl));
        }
    }
    for node in &file.nodes {
        let (_, cert, key) = file.tls_paths(node.id).ok_or(CertError::NoTls)?;
        if cert.exists() && key.exists() {
            out.push(Outcome::Kept(cert));
            out.push(Outcome::Kept(key));
            continue;
        }
        let uri = format!("{}{}", lotse_rt::PeerIdentity::NODE_URI, node.id);
        let mut sans = vec![SanType::URI(uri.try_into().map_err(|e| cert_err("the node URI", e))?)];
        // Prometheus checks the metrics endpoint's name too (ADR 0117); a
        // wildcard bind address names no host.
        let metrics = node
            .metrics
            .iter()
            .filter_map(|a| host_of(a))
            .filter(|h| h.parse::<std::net::IpAddr>().map_or(true, |ip| !ip.is_unspecified()));
        let mut hosts: Vec<String> =
            [&node.peer, &node.client].iter().filter_map(|a| host_of(a)).chain(metrics).map(String::from).collect();
        hosts.extend(kafka_names(file, node.id, host_of(&node.client).unwrap_or_default()));
        hosts.sort_unstable();
        hosts.dedup();
        for h in &hosts {
            sans.push(san(h)?);
        }
        let (pem, key_pem) = issue(&ca, &format!("node-{}", node.id), sans, true, days)?;
        write(&cert, &pem, false)?;
        write(&key, &key_pem, true)?;
        out.push(Outcome::Wrote(cert));
        out.push(Outcome::Wrote(key));
    }
    Ok(out)
}

/// The renewal CA (ADR 0123) at `[tls] renewal_ca` and its key, unless
/// they exist: an intermediate CA signed by the cluster's CA, for client
/// certificates only (extended key usage client authentication), valid for
/// `days`. Every node gets both files; the metadata leader renews client
/// certificates with it, and no renewed certificate outlives it.
pub fn renewal_ca(file: &ClusterFile, days: u32) -> Result<Vec<Outcome>, CertError> {
    let (cert, key) = file.renewal_paths().ok_or(CertError::NoRenewalCa)?;
    let ca_path = PathBuf::from(file.tls.ca.as_deref().ok_or(CertError::NoTls)?);
    if !ca_path.exists() || !ca_key_path(&ca_path).exists() {
        return Err(CertError::NoCa(ca_key_path(&ca_path).display().to_string()));
    }
    if cert.exists() && key.exists() {
        return Ok(vec![Outcome::Kept(cert), Outcome::Kept(key)]);
    }
    let ca = load_or_make_ca(&ca_path, &mut Vec::new())?;
    let mut params = CertificateParams::default();
    params.is_ca = IsCa::Ca(BasicConstraints::Constrained(0));
    params.distinguished_name.push(DnType::CommonName, "Lotse renewal CA");
    params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::DigitalSignature];
    // Client certificates only: a verifier that checks usage along the
    // chain refuses a server certificate from it.
    params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ClientAuth];
    params.use_authority_key_identifier_extension = true;
    (params.not_before, params.not_after) = validity(days);
    let pair = KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256).map_err(|e| cert_err("the renewal CA key", e))?;
    let made = params.signed_by(&pair, ca.issuer()).map_err(|e| cert_err("the renewal CA", e))?;
    write(&cert, &made.pem(), false)?;
    write(&key, &pair.serialize_pem(), true)?;
    Ok(vec![Outcome::Wrote(cert), Outcome::Wrote(key)])
}

/// Writes `text` to `path` in place of what is there: to a file beside it
/// first, then renamed over it, so a reader sees the old file or the new
/// one, never half of one.
pub fn replace(path: &Path, text: &str, secret: bool) -> Result<(), CertError> {
    let mut tmp = path.as_os_str().to_owned();
    tmp.push(".new");
    let tmp = PathBuf::from(tmp);
    let _ = std::fs::remove_file(&tmp);
    write(&tmp, text, secret)?;
    std::fs::rename(&tmp, path).map_err(|source| CertError::Io { path: path.display().to_string(), source })
}

/// A client certificate for `principal` (its common name, which a node
/// takes as the principal), signed by the cluster's CA, as
/// `<out>/<principal>.pem` and `.key`, valid for `days`. Never over
/// existing files.
pub fn client_cert(file: &ClusterFile, principal: &str, out_dir: &Path, days: u32) -> Result<Vec<Outcome>, CertError> {
    check_name(principal)?;
    let ca_path = PathBuf::from(file.tls.ca.as_deref().ok_or(CertError::NoTls)?);
    if !ca_path.exists() || !ca_key_path(&ca_path).exists() {
        return Err(CertError::NoCa(ca_key_path(&ca_path).display().to_string()));
    }
    let ca = load_or_make_ca(&ca_path, &mut Vec::new())?;
    let cert = out_dir.join(format!("{principal}.pem"));
    let key = out_dir.join(format!("{principal}.key"));
    for p in [&cert, &key] {
        if p.exists() {
            return Err(CertError::Io {
                path: p.display().to_string(),
                source: std::io::Error::new(std::io::ErrorKind::AlreadyExists, "exists already; not overwritten"),
            });
        }
    }
    let (pem, key_pem) = issue(&ca, principal, Vec::new(), false, days)?;
    write(&cert, &pem, false)?;
    write(&key, &key_pem, true)?;
    Ok(vec![Outcome::Wrote(cert), Outcome::Wrote(key)])
}

fn check_name(principal: &str) -> Result<(), CertError> {
    let ok = |c: char| c.is_ascii_alphanumeric() || "._-@".contains(c);
    if principal.is_empty() || principal.len() > 128 || !principal.chars().all(ok) || principal.starts_with('.') {
        return Err(CertError::BadName(principal.into()));
    }
    Ok(())
}

/// A signing request that was read and found fit to sign.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CsrInfo {
    /// SHA-256 of the public key, hex: what the requester can compare with
    /// their own key before the CA holder signs.
    pub key_fingerprint: String,
}

/// What `sign_csr` made.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Signed {
    /// The certificate, PEM.
    pub pem: String,
    /// The certificate, DER: what the cluster records.
    pub der: Vec<u8>,
    /// The issuer fingerprint: SHA-256 of the issuer's name and the
    /// authority key identifier, as a node tells issuers apart (ADR 0096).
    pub issuer: [u8; 32],
    /// The serial number, big-endian.
    pub serial: Vec<u8>,
    /// First millisecond it is valid in, since the Unix epoch.
    pub not_before_ms: u64,
    /// Millisecond it ends in.
    pub not_after_ms: u64,
}

/// Reads a PKCS#10 signing request (DER) for `principal` and checks what the
/// CA holder is about to put a name to: the request is signed with the key
/// it names (so the requester holds it), the key is ECDSA P-256, and the
/// request's own name, if it has one, is the principal. Everything else the
/// request asks for (extensions, alternative names, a CA flag) is ignored:
/// the certificate is made from the key and the principal only.
pub fn read_csr(der: &[u8], principal: &str) -> Result<CsrInfo, CertError> {
    check_name(principal)?;
    let csr = parse_csr(der)?;
    let names: Vec<_> = csr.params.distinguished_name.iter().collect();
    for (ty, value) in names {
        if *ty == DnType::CommonName && !matches!(value, rcgen::DnValue::Utf8String(v) if v == principal) {
            return Err(CertError::BadRequest(format!("its name is not {principal}")));
        }
    }
    Ok(CsrInfo { key_fingerprint: hex(&Sha256::digest(csr.public_key.der_bytes())) })
}

fn parse_csr(der: &[u8]) -> Result<rcgen::CertificateSigningRequestParams, CertError> {
    let csr = rcgen::CertificateSigningRequestParams::from_der(&der.into())
        .map_err(|e| CertError::BadRequest(format!("not a PKCS#10 request signed by its own key ({e})")))?;
    if csr.public_key.algorithm() != &rcgen::PKCS_ECDSA_P256_SHA256 {
        return Err(CertError::BadRequest("the key is not ECDSA P-256".into()));
    }
    Ok(csr)
}

/// Signs the request `der` with the cluster's CA as a client certificate for
/// `principal`, valid for `days`. Nothing is written.
pub fn sign_csr(file: &ClusterFile, der: &[u8], principal: &str, days: u32) -> Result<Signed, CertError> {
    read_csr(der, principal)?;
    let csr = parse_csr(der)?;
    let ca_path = PathBuf::from(file.tls.ca.as_deref().ok_or(CertError::NoTls)?);
    if !ca_path.exists() || !ca_key_path(&ca_path).exists() {
        return Err(CertError::NoCa(ca_key_path(&ca_path).display().to_string()));
    }
    let ca = load_or_make_ca(&ca_path, &mut Vec::new())?;
    let params = client_params(principal, days);
    let cert = params.signed_by(&csr.public_key, ca.issuer()).map_err(|e| cert_err(principal, e))?;
    let bytes = cert.der().to_vec();
    let facts =
        lotse_auth::x509::facts(&bytes).ok_or_else(|| cert_err(principal, "the signed certificate does not parse"))?;
    Ok(Signed {
        pem: cert.pem(),
        issuer: facts.issuer,
        serial: facts.serial,
        not_before_ms: facts.not_before_ms,
        not_after_ms: facts.not_after_ms,
        der: bytes,
    })
}

/// Writes a signed certificate as `<dir>/<principal>.pem`, never over a file.
pub fn write_certificate(dir: &Path, principal: &str, pem: &str) -> Result<PathBuf, CertError> {
    check_name(principal)?;
    let path = dir.join(format!("{principal}.pem"));
    write(&path, pem, false)?;
    Ok(path)
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// Adds the certificate in the PEM file `cert` to the revocation list
/// `[tls] crl` names, signed by the cluster's CA. Running nodes refuse it
/// and end its connections once the new list reaches them.
pub fn revoke(file: &ClusterFile, cert: &Path) -> Result<Revoked, CertError> {
    let crl_path = file.crl_path().ok_or(CertError::NoCrl)?;
    let ca_path = PathBuf::from(file.tls.ca.as_deref().ok_or(CertError::NoTls)?);
    if !ca_path.exists() || !ca_key_path(&ca_path).exists() {
        return Err(CertError::NoCa(ca_key_path(&ca_path).display().to_string()));
    }
    let ca = load_or_make_ca(&ca_path, &mut Vec::new())?;
    let ca_pem = read(&ca_path)?;
    let (_, ca_block) = x509_parser::pem::parse_x509_pem(ca_pem.as_bytes()).map_err(|e| cert_err("the CA", e))?;
    let ca_parsed = ca_block.parse_x509().map_err(|e| cert_err("the CA", e))?;

    let what = cert.display().to_string();
    let pem = read(cert)?;
    let (_, block) = x509_parser::pem::parse_x509_pem(pem.as_bytes()).map_err(|e| cert_err(&what, e))?;
    let parsed = block.parse_x509().map_err(|e| cert_err(&what, e))?;
    if parsed.issuer().as_raw() != ca_parsed.subject().as_raw() {
        return Err(CertError::NotOurs(what));
    }
    let serial = parsed.raw_serial().to_vec();

    // What the list says so far: its entries are kept, its number goes up.
    let mut revoked = Vec::new();
    let mut number = 1u64;
    if crl_path.exists() {
        let text = read(&crl_path)?;
        let crl_what = crl_path.display().to_string();
        let (_, block) = x509_parser::pem::parse_x509_pem(text.as_bytes()).map_err(|e| cert_err(&crl_what, e))?;
        let (_, list) =
            <x509_parser::revocation_list::CertificateRevocationList as x509_parser::prelude::FromDer<_>>::from_der(
                &block.contents,
            )
            .map_err(|e| cert_err(&crl_what, e))?;
        if list.issuer().as_raw() != ca_parsed.subject().as_raw() {
            return Err(CertError::Cert { what: crl_what, detail: "was not signed by the cluster's CA".into() });
        }
        if let Some(n) = list.crl_number() {
            number = n.to_bytes_be().iter().fold(0u64, |acc, b| acc.saturating_mul(256).saturating_add(u64::from(*b)));
        }
        number = number.saturating_add(1);
        for r in list.iter_revoked_certificates() {
            revoked.push(RevokedCertParams {
                serial_number: SerialNumber::from_slice(r.raw_serial()),
                revocation_time: r.revocation_date.to_datetime(),
                reason_code: None,
                invalidity_date: None,
            });
        }
    }
    let already = revoked.iter().any(|r| r.serial_number.as_ref() == serial.as_slice());
    if !already {
        revoked.push(RevokedCertParams {
            serial_number: SerialNumber::from_slice(&serial),
            revocation_time: now(),
            reason_code: None,
            invalidity_date: None,
        });
    }
    replace(&crl_path, &revocation_list(&ca, revoked, number)?, false)?;
    let serial = serial.iter().map(|b| format!("{b:02x}")).collect();
    Ok(Revoked { serial, already, crl: crl_path })
}

/// A certificate's expiry, read from a PEM file: the seconds until it ends
/// (negative once it has).
pub fn expires_in(path: &Path) -> Result<i64, CertError> {
    let what = path.display().to_string();
    let pem = read(path)?;
    let (_, block) = x509_parser::pem::parse_x509_pem(pem.as_bytes()).map_err(|e| cert_err(&what, e))?;
    let parsed = block.parse_x509().map_err(|e| cert_err(&what, e))?;
    Ok((parsed.validity().not_after.to_datetime() - now()).whole_seconds())
}

/// The command line runs outside any node, on the real clock.
fn now() -> OffsetDateTime {
    OffsetDateTime::now_utc()
}

fn revocation_list(ca: &Ca, revoked: Vec<RevokedCertParams>, number: u64) -> Result<String, CertError> {
    let now = now();
    let params = CertificateRevocationListParams {
        this_update: now,
        next_update: now + Duration::days(CRL_DAYS),
        crl_number: SerialNumber::from(number),
        issuing_distribution_point: None,
        revoked_certs: revoked,
        key_identifier_method: KeyIdMethod::Sha256,
    };
    let list = params.signed_by(ca.issuer()).map_err(|e| cert_err("the revocation list", e))?;
    list.pem().map_err(|e| cert_err("the revocation list", e))
}

fn load_or_make_ca(path: &Path, out: &mut Vec<Outcome>) -> Result<Ca, CertError> {
    let key_path = ca_key_path(path);
    if path.exists() || key_path.exists() {
        let cert_pem = read(path)?;
        let key_pem = read(&key_path)?;
        let key = KeyPair::from_pem(&key_pem).map_err(|e| cert_err("the CA key", e))?;
        let (_, pem) =
            x509_parser::pem::parse_x509_pem(cert_pem.as_bytes()).map_err(|e| cert_err("the CA certificate", e))?;
        let parsed = pem.parse_x509().map_err(|e| cert_err("the CA certificate", e))?;
        if parsed.public_key().subject_public_key.data.as_ref() != key.public_key_raw() {
            return Err(CertError::Cert {
                what: key_path.display().to_string(),
                detail: format!("is not the key of {}", path.display()),
            });
        }
        // Signing needs the CA as rcgen sees it: its name and key, which
        // is all that ends up in what it issues.
        let issuer = rcgen::Issuer::from_ca_cert_pem(&cert_pem, key).map_err(|e| cert_err("the CA certificate", e))?;
        out.push(Outcome::Kept(path.to_path_buf()));
        out.push(Outcome::Kept(key_path));
        return Ok(Ca { issuer });
    }
    let mut params = CertificateParams::default();
    params.is_ca = IsCa::Ca(BasicConstraints::Constrained(0));
    params.distinguished_name.push(DnType::CommonName, "Lotse cluster CA");
    params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
    (params.not_before, params.not_after) = validity(CA_DAYS);
    let key = KeyPair::generate().map_err(|e| cert_err("the CA key", e))?;
    let cert = params.self_signed(&key).map_err(|e| cert_err("the CA certificate", e))?;
    write(path, &cert.pem(), false)?;
    write(&key_path, &key.serialize_pem(), true)?;
    out.push(Outcome::Wrote(path.to_path_buf()));
    out.push(Outcome::Wrote(key_path));
    Ok(Ca { issuer: rcgen::Issuer::new(params, key) })
}

/// From a little before now, for clocks slightly behind, to `days` ahead.
fn validity(days: u32) -> (OffsetDateTime, OffsetDateTime) {
    let now = now();
    (now - Duration::minutes(5), now + Duration::days(i64::from(days)))
}

fn issue(
    ca: &Ca,
    common_name: &str,
    sans: Vec<SanType>,
    server: bool,
    days: u32,
) -> Result<(String, String), CertError> {
    let mut params = CertificateParams::default();
    (params.not_before, params.not_after) = validity(days);
    params.distinguished_name.push(DnType::CommonName, common_name);
    params.subject_alt_names = sans;
    params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
    params.extended_key_usages = if server {
        vec![ExtendedKeyUsagePurpose::ServerAuth, ExtendedKeyUsagePurpose::ClientAuth]
    } else {
        vec![ExtendedKeyUsagePurpose::ClientAuth]
    };
    params.use_authority_key_identifier_extension = true;
    let key = KeyPair::generate().map_err(|e| cert_err(common_name, e))?;
    let cert = params.signed_by(&key, ca.issuer()).map_err(|e| cert_err(common_name, e))?;
    Ok((cert.pem(), key.serialize_pem()))
}

/// What a client certificate is: a name, a validity, and use for client
/// authentication only; nothing a requester can add to it.
fn client_params(principal: &str, days: u32) -> CertificateParams {
    let mut params = CertificateParams::default();
    (params.not_before, params.not_after) = validity(days);
    params.distinguished_name.push(DnType::CommonName, principal);
    params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
    params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ClientAuth];
    params.use_authority_key_identifier_extension = true;
    params
}

/// The names a Kafka client may check node `id`'s certificate for (ADR 0150): the host each listener advertises for
/// it, which is what a client connects to and names in TLS, and each listener's server names that a certificate can
/// carry, for a client that bootstraps by one. A server name with a `*` that is not its whole first label matches
/// names no certificate wildcard does; nodes are reached by their advertised hosts all the same.
fn kafka_names(file: &ClusterFile, id: u64, client_host: &str) -> Vec<String> {
    let Some(kafka) = &file.kafka else { return Vec::new() };
    let mut names = Vec::new();
    for l in &kafka.config().listeners {
        let port = l.port_in(kafka.port).unwrap_or_default();
        if let Some(host) = host_of(&l.advertised(id, client_host, port)) {
            names.push(host.to_owned());
        }
        let carried = |n: &&String| !n.contains('*') || (n.starts_with("*.") && n.matches('*').count() == 1);
        names.extend(l.server_names.iter().filter(carried).map(|n| n.to_ascii_lowercase()));
    }
    names
}

fn san(host: &str) -> Result<SanType, CertError> {
    Ok(match host.parse::<std::net::IpAddr>() {
        Ok(ip) => SanType::IpAddress(ip),
        Err(_) => SanType::DnsName(host.try_into().map_err(|e| cert_err(host, e))?),
    })
}

fn cert_err(what: &str, e: impl std::fmt::Display) -> CertError {
    CertError::Cert { what: what.into(), detail: e.to_string() }
}

fn read(path: &Path) -> Result<String, CertError> {
    std::fs::read_to_string(path).map_err(|source| CertError::Io { path: path.display().to_string(), source })
}

/// Writes a new file; a key is readable by its owner only.
fn write(path: &Path, text: &str, secret: bool) -> Result<(), CertError> {
    let io = |source| CertError::Io { path: path.display().to_string(), source };
    if let Some(dir) = path.parent().filter(|d| !d.as_os_str().is_empty()) {
        std::fs::create_dir_all(dir).map_err(io)?;
    }
    let mut open = std::fs::OpenOptions::new();
    open.write(true).create_new(true);
    #[cfg(unix)]
    if secret {
        std::os::unix::fs::OpenOptionsExt::mode(&mut open, 0o600);
    }
    #[cfg(not(unix))]
    let _ = secret;
    use std::io::Write as _;
    let mut f = open.open(path).map_err(io)?;
    f.write_all(text.as_bytes()).and_then(|()| f.sync_all()).map_err(io)
}
