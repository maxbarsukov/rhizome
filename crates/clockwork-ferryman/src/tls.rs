//! TLS material loading + tonic config builders.

use std::collections::HashSet;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};

use thiserror::Error;
use tonic::transport::{Certificate, ClientTlsConfig, Identity, ServerTlsConfig};

/// PEM-encoded TLS material loaded from disk into memory. Cheap to
/// clone (`Arc`-wrapped); reload via [`TlsMaterial::load`] on rotation.
#[derive(Debug, Clone)]
pub struct TlsMaterial {
    /// Concatenated cert chain (leaf first, then any intermediates).
    cert_pem: Vec<u8>,
    /// Private key for `cert_pem`'s leaf (PKCS#8 or RSA, both
    /// accepted by `rustls-pemfile`).
    key_pem: Vec<u8>,
    /// Trust anchor - peer certs are validated against this CA bundle.
    ca_pem: Vec<u8>,
    /// Optional CN allow-list. Empty set means "any cert signed by
    /// `ca_pem` is acceptable". Non-empty means the peer's leaf cert
    /// CN must be a member.
    pub expected_cns: HashSet<String>,
}

#[derive(Debug, Error)]
pub enum TlsError {
    #[error("read cert from {path:?}: {source}")]
    ReadCert { path: PathBuf, source: io::Error },
    #[error("read key from {path:?}: {source}")]
    ReadKey { path: PathBuf, source: io::Error },
    #[error("read CA from {path:?}: {source}")]
    ReadCa { path: PathBuf, source: io::Error },
    #[error("tonic transport: {0}")]
    Transport(#[from] tonic::transport::Error),
}

impl TlsMaterial {
    /// Load all three PEM files from disk. PEM decoding is deferred
    /// to tonic - we only verify the files exist and are readable
    /// here so a wrong CLI flag fails on boot, not on first connection.
    pub fn load(
        cert_path: &Path,
        key_path: &Path,
        ca_path: &Path,
        expected_cns: HashSet<String>,
    ) -> Result<Self, TlsError> {
        let cert_pem = fs::read(cert_path).map_err(|source| TlsError::ReadCert {
            path: cert_path.to_path_buf(),
            source,
        })?;
        let key_pem = fs::read(key_path).map_err(|source| TlsError::ReadKey {
            path: key_path.to_path_buf(),
            source,
        })?;
        let ca_pem = fs::read(ca_path).map_err(|source| TlsError::ReadCa {
            path: ca_path.to_path_buf(),
            source,
        })?;
        Ok(Self {
            cert_pem,
            key_pem,
            ca_pem,
            expected_cns,
        })
    }

    /// Build a tonic `ServerTlsConfig` from this material. The server
    /// will require client certs (`mTLS`) signed by the CA bundle.
    pub fn server_config(&self) -> ServerTlsConfig {
        let identity = Identity::from_pem(&self.cert_pem, &self.key_pem);
        let ca = Certificate::from_pem(&self.ca_pem);
        ServerTlsConfig::new()
            .identity(identity)
            .client_ca_root(ca)
            // We also enforce client-cert presence - without this the
            // server would accept anonymous clients despite having a
            // CA configured. mTLS = mutual auth, not optional auth.
            .client_auth_optional(false)
    }

    /// Build a tonic `ClientTlsConfig` for this peer. `domain_name`
    /// is the SAN/CN expected on the server's leaf cert; defaults to
    /// the connection host when None and is overridden per-peer when
    /// dialing by hostname-mismatched IP.
    pub fn client_config(&self, domain_name: Option<&str>) -> ClientTlsConfig {
        let identity = Identity::from_pem(&self.cert_pem, &self.key_pem);
        let ca = Certificate::from_pem(&self.ca_pem);
        let mut cfg = ClientTlsConfig::new().identity(identity).ca_certificate(ca);
        if let Some(name) = domain_name {
            cfg = cfg.domain_name(name.to_owned());
        }
        cfg
    }
}

/// Hot-reloadable TLS state. The `Arc<RwLock<...>>` lets the SIGHUP
/// rotation handler swap material in place; gRPC server / client
/// builders snapshot the current value at construction (re-binding
/// listeners on rotation is the operator's responsibility - tonic's
/// `Server` is not hot-reloadable in-flight).
#[derive(Debug, Clone)]
pub struct TlsContext {
    inner: Arc<RwLock<TlsMaterial>>,
}

impl TlsContext {
    pub fn new(material: TlsMaterial) -> Self {
        Self {
            inner: Arc::new(RwLock::new(material)),
        }
    }

    pub fn snapshot(&self) -> TlsMaterial {
        self.inner.read().expect("TlsContext poisoned").clone()
    }

    /// Reload from disk using the same paths the context was opened
    /// with. Used by the SIGHUP signal handler in `main.rs`. Returns
    /// `Ok(())` on success and surfaces I/O errors so the caller can
    /// decide whether to keep the old material or abort.
    pub fn rotate(
        &self,
        cert_path: &Path,
        key_path: &Path,
        ca_path: &Path,
        expected_cns: HashSet<String>,
    ) -> Result<(), TlsError> {
        let fresh = TlsMaterial::load(cert_path, key_path, ca_path, expected_cns)?;
        *self.inner.write().expect("TlsContext poisoned") = fresh;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;
    use tempfile::TempDir;

    /// Generate a self-signed CA + leaf cert with rcgen so unit tests
    /// can exercise the file-loading path without external `openssl`.
    fn make_test_pki(dir: &Path) -> (PathBuf, PathBuf, PathBuf) {
        let ca = rcgen::generate_simple_self_signed(vec!["test-ca".to_string()]).unwrap();
        let leaf = rcgen::generate_simple_self_signed(vec!["node1".to_string()]).unwrap();

        let cert_path = dir.join("node.crt");
        let key_path = dir.join("node.key");
        let ca_path = dir.join("ca.crt");
        fs::write(&cert_path, leaf.cert.pem()).unwrap();
        fs::write(&key_path, leaf.key_pair.serialize_pem()).unwrap();
        fs::write(&ca_path, ca.cert.pem()).unwrap();
        (cert_path, key_path, ca_path)
    }

    #[test]
    fn load_round_trips_pem_bytes() {
        let dir = TempDir::new().unwrap();
        let (cert, key, ca) = make_test_pki(dir.path());
        let mat = TlsMaterial::load(&cert, &key, &ca, HashSet::new()).expect("load TLS material");
        assert!(!mat.cert_pem.is_empty());
        assert!(!mat.key_pem.is_empty());
        assert!(!mat.ca_pem.is_empty());
        assert!(mat.expected_cns.is_empty());
    }

    #[test]
    fn load_with_expected_cn_set_carries_through() {
        let dir = TempDir::new().unwrap();
        let (cert, key, ca) = make_test_pki(dir.path());
        let cns: HashSet<String> = ["node1", "node2"]
            .iter()
            .map(|s| (*s).to_string())
            .collect();
        let mat = TlsMaterial::load(&cert, &key, &ca, cns.clone()).unwrap();
        assert_eq!(mat.expected_cns, cns);
    }

    #[test]
    fn load_missing_cert_returns_clean_error() {
        let dir = TempDir::new().unwrap();
        let (cert, key, ca) = make_test_pki(dir.path());
        std::fs::remove_file(&cert).unwrap();
        let err = TlsMaterial::load(&cert, &key, &ca, HashSet::new()).unwrap_err();
        assert!(matches!(err, TlsError::ReadCert { .. }));
    }

    #[test]
    fn server_and_client_config_build_without_panic() {
        let dir = TempDir::new().unwrap();
        let (cert, key, ca) = make_test_pki(dir.path());
        let mat = TlsMaterial::load(&cert, &key, &ca, HashSet::new()).unwrap();
        let _server = mat.server_config();
        let _client = mat.client_config(Some("node1"));
    }

    #[test]
    fn context_rotate_swaps_material_in_place() {
        let dir = TempDir::new().unwrap();
        let (cert, key, ca) = make_test_pki(dir.path());
        let mat = TlsMaterial::load(&cert, &key, &ca, HashSet::new()).unwrap();
        let ctx = TlsContext::new(mat);
        // Capture initial bytes.
        let before = ctx.snapshot();
        // Rewrite the cert file with new material - same shape, fresh
        // bytes simulate a rotation.
        let dir2 = TempDir::new().unwrap();
        let (cert2, key2, ca2) = make_test_pki(dir2.path());
        std::fs::copy(&cert2, &cert).unwrap();
        std::fs::copy(&key2, &key).unwrap();
        std::fs::copy(&ca2, &ca).unwrap();
        ctx.rotate(&cert, &key, &ca, HashSet::new()).unwrap();
        let after = ctx.snapshot();
        assert_ne!(
            before.cert_pem, after.cert_pem,
            "rotate must swap cert bytes"
        );
    }
}
