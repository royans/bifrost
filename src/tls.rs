use crate::config::{bifrost_dir, ensure_secure_dir, write_secret_file, DEFAULT_HOST};
use anyhow::{Context, Result};
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime};
use rustls::{
    ClientConfig, DigitallySignedStruct, Error as RustlsError, RootCertStore, ServerConfig,
    SignatureScheme,
};
use std::fs::File;
use std::io::BufReader;
use std::path::Path;
use std::sync::Arc;

#[allow(deprecated)]
pub fn install_crypto_provider() {
    let _ = rustls::crypto::ring::default_provider().install_default();
}

/// Load a `ServerConfig` from PEM files, or generate a self-signed cert in `tls_dir` if `self_signed` is true.
pub fn load_or_generate_server_tls(
    cert_path: Option<&Path>,
    key_path: Option<&Path>,
    tls_dir: &Path,
    self_signed: bool,
) -> Result<Arc<ServerConfig>> {
    install_crypto_provider();

    let (cert_file, key_file) = match (cert_path, key_path) {
        (Some(c), Some(k)) => (c.to_path_buf(), k.to_path_buf()),
        _ if self_signed => {
            ensure_secure_dir(tls_dir)?;
            let c = tls_dir.join("cert.pem");
            let k = tls_dir.join("key.pem");
            if !c.exists() || !k.exists() {
                let subject_alt_names = vec![
                    DEFAULT_HOST.to_string(),
                    "localhost".to_string(),
                    "127.0.0.1".to_string(),
                    "::1".to_string(),
                ];
                let cert = rcgen::generate_simple_self_signed(subject_alt_names)
                    .context("Failed to generate self-signed certificate")?;
                write_secret_file(&c, cert.cert.pem().as_bytes())?;
                write_secret_file(&k, cert.key_pair.serialize_pem().as_bytes())?;
            }
            (c, k)
        }
        _ => {
            anyhow::bail!(
                "TLS cert and key are required (pass --tls-cert/--tls-key, --self-signed, or --plain-http)"
            );
        }
    };

    let certs: Vec<CertificateDer<'static>> = {
        let mut reader = BufReader::new(
            File::open(&cert_file)
                .with_context(|| format!("Failed to open TLS cert {}", cert_file.display()))?,
        );
        rustls_pemfile::certs(&mut reader)
            .collect::<std::result::Result<Vec<_>, _>>()
            .context("Failed to parse TLS certificates")?
    };
    if certs.is_empty() {
        anyhow::bail!("No certificates found in {}", cert_file.display());
    }

    let key: PrivateKeyDer<'static> = {
        let mut reader = BufReader::new(
            File::open(&key_file)
                .with_context(|| format!("Failed to open TLS key {}", key_file.display()))?,
        );
        rustls_pemfile::private_key(&mut reader)
            .context("Failed to parse TLS private key")?
            .context("No private key found in key file")?
    };

    let mut config = ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .context("Failed to build rustls ServerConfig")?;
    config.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    Ok(Arc::new(config))
}

#[derive(Debug)]
struct NoVerifier;

impl ServerCertVerifier for NoVerifier {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> std::result::Result<ServerCertVerified, RustlsError> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, RustlsError> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn verify_tls13_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, RustlsError> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        vec![
            SignatureScheme::RSA_PKCS1_SHA256,
            SignatureScheme::ECDSA_NISTP256_SHA256,
            SignatureScheme::ED25519,
            SignatureScheme::RSA_PSS_SHA256,
        ]
    }
}

pub fn build_client_tls_config(
    ca_cert: Option<&Path>,
    insecure: bool,
) -> Result<Arc<ClientConfig>> {
    install_crypto_provider();

    if insecure {
        let cfg = ClientConfig::builder()
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(NoVerifier))
            .with_no_client_auth();
        return Ok(Arc::new(cfg));
    }

    let mut root_store = RootCertStore::empty();
    root_store.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());

    if let Some(ca_path) = ca_cert {
        let mut reader = BufReader::new(
            File::open(ca_path)
                .with_context(|| format!("Failed to open CA cert {}", ca_path.display()))?,
        );
        let certs: Vec<CertificateDer<'static>> = rustls_pemfile::certs(&mut reader)
            .collect::<std::result::Result<Vec<_>, _>>()
            .context("Failed to parse CA cert")?;
        for cert in certs {
            root_store
                .add(cert)
                .context("Failed to add CA cert to store")?;
        }
    } else if let Ok(dir) = bifrost_dir() {
        let auto_cert = dir.join("tls").join("cert.pem");
        if auto_cert.exists() {
            if let Ok(file) = File::open(&auto_cert) {
                let mut reader = BufReader::new(file);
                for cert in rustls_pemfile::certs(&mut reader).flatten() {
                    let _ = root_store.add(cert);
                }
            }
        }
    }

    let cfg = ClientConfig::builder()
        .with_root_certificates(root_store)
        .with_no_client_auth();
    Ok(Arc::new(cfg))
}
