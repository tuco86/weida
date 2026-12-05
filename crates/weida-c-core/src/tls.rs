//! TLS values for the protocol libraries (feature `tls`): a client and a
//! server builder that produce the rustls configurations the libraries
//! take, so one Rust implementation backs every library's
//! `<p>_tls_client_*` and `<p>_tls_server_*` exports.
//!
//! Every configuration is made on `rustls::crypto::aws_lc_rs`, named
//! explicitly rather than taken from the process default (decision 0048).
//! Keys are held as PEM bytes in zeroizing memory until the configuration
//! is built; a built `rustls` configuration keeps its own copy.

use std::fmt;
use std::path::Path;
use std::sync::Arc;

use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::{CryptoProvider, aws_lc_rs};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime};
use rustls::server::WebPkiClientVerifier;
use rustls::{ClientConfig, DigitallySignedStruct, RootCertStore, ServerConfig, SignatureScheme};
use zeroize::Zeroizing;

/// Why TLS material was refused: its text, for the library's `Tls` error.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TlsError(String);

impl fmt::Display for TlsError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for TlsError {}

fn refused(what: impl fmt::Display) -> TlsError {
    TlsError(what.to_string())
}

fn provider() -> Arc<CryptoProvider> {
    Arc::new(aws_lc_rs::default_provider())
}

/// How a client judges the server's certificate.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Verify {
    /// The chain must lead to a trust anchor and name the server.
    #[default]
    Verify,
    /// Any certificate is accepted (nng's `AuthMode::None`). The handshake
    /// is encrypted and authenticates nobody.
    None,
}

/// How a server judges the client's certificate.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ClientAuth {
    /// No client certificate is asked for.
    #[default]
    None,
    /// One is asked for and verified when presented.
    Optional,
    /// One is required and verified.
    Required,
}

/// A certificate chain and its private key as PEM; the key is wiped when
/// this is dropped.
#[derive(Clone)]
struct IdentityPem {
    chain: Vec<u8>,
    key: Zeroizing<Vec<u8>>,
}

impl IdentityPem {
    fn parse(&self) -> Result<(Vec<CertificateDer<'static>>, PrivateKeyDer<'static>), TlsError> {
        let chain = certificates(&self.chain)?;
        if chain.is_empty() {
            return Err(refused("the identity holds no certificate"));
        }
        let key = PrivateKeyDer::from_pem_slice(&self.key)
            .map_err(|e| refused(format!("the identity's private key is not PEM: {e}")))?;
        Ok((chain, key))
    }
}

fn certificates(pem: &[u8]) -> Result<Vec<CertificateDer<'static>>, TlsError> {
    CertificateDer::pem_slice_iter(pem)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| refused(format!("a certificate is not PEM: {e}")))
}

fn roots(anchors: &[CertificateDer<'static>]) -> Result<RootCertStore, TlsError> {
    let mut store = RootCertStore::empty();
    for anchor in anchors {
        store
            .add(anchor.clone())
            .map_err(|e| refused(format!("a trust anchor was refused: {e}")))?;
    }
    Ok(store)
}

/// What a client dials with: the rustls configuration and the name the
/// server's certificate must carry, when the caller set one.
#[derive(Clone)]
pub struct ClientTls {
    pub config: Arc<ClientConfig>,
    pub server_name: Option<ServerName<'static>>,
}

/// A client's TLS terms under construction.
#[derive(Clone, Default)]
pub struct ClientTlsBuilder {
    anchors: Vec<CertificateDer<'static>>,
    identity: Option<IdentityPem>,
    server_name: Option<String>,
    verify: Verify,
}

impl ClientTlsBuilder {
    pub fn new() -> ClientTlsBuilder {
        ClientTlsBuilder::default()
    }

    /// Adds every certificate of `pem` as a trust anchor; returns how many.
    pub fn add_anchors_pem(&mut self, pem: &[u8]) -> Result<usize, TlsError> {
        let added = certificates(pem)?;
        // Refuse a certificate the store would refuse now, not at build.
        roots(&added)?;
        let n = added.len();
        self.anchors.extend(added);
        Ok(n)
    }

    /// Adds the certificates of the PEM file at `path` as trust anchors.
    pub fn add_anchors_path(&mut self, path: &Path) -> Result<usize, TlsError> {
        let pem = std::fs::read(path)
            .map_err(|e| refused(format!("cannot read {}: {e}", path.display())))?;
        self.add_anchors_pem(&pem)
    }

    /// The client's own identity, for a server that asks for one: a PEM
    /// certificate chain and its PEM private key.
    pub fn set_identity_pem(&mut self, chain: &[u8], key: &[u8]) -> Result<(), TlsError> {
        let identity = IdentityPem {
            chain: chain.to_vec(),
            key: Zeroizing::new(key.to_vec()),
        };
        identity.parse()?;
        self.identity = Some(identity);
        Ok(())
    }

    /// The name the server's certificate must carry: a DNS name or an IP
    /// address. Without one, the library names the host it dials.
    pub fn set_server_name(&mut self, name: &str) -> Result<(), TlsError> {
        ServerName::try_from(name.to_owned())
            .map_err(|e| refused(format!("`{name}` is not a server name: {e}")))?;
        self.server_name = Some(name.to_owned());
        Ok(())
    }

    pub fn set_verify(&mut self, verify: Verify) {
        self.verify = verify;
    }

    /// Builds the configuration. Verification with no trust anchor would
    /// fail every handshake, so it is refused here with a reason.
    pub fn build(&self) -> Result<ClientTls, TlsError> {
        let provider = provider();
        let versions = ClientConfig::builder_with_provider(Arc::clone(&provider))
            .with_safe_default_protocol_versions()
            .map_err(refused)?;
        let wants_cert = match self.verify {
            Verify::Verify => {
                if self.anchors.is_empty() {
                    return Err(refused(
                        "verifying the server needs a trust anchor and none was added",
                    ));
                }
                versions.with_root_certificates(roots(&self.anchors)?)
            }
            Verify::None => versions
                .dangerous()
                .with_custom_certificate_verifier(Arc::new(AcceptAny(provider))),
        };
        let config = match &self.identity {
            Some(identity) => {
                let (chain, key) = identity.parse()?;
                wants_cert
                    .with_client_auth_cert(chain, key)
                    .map_err(|e| refused(format!("the client identity was refused: {e}")))?
            }
            None => wants_cert.with_no_client_auth(),
        };
        let server_name = self
            .server_name
            .as_ref()
            .map(|name| ServerName::try_from(name.clone()).map_err(refused))
            .transpose()?;
        Ok(ClientTls {
            config: Arc::new(config),
            server_name,
        })
    }
}

/// Accepts every server certificate; the handshake's signatures are still
/// checked, so the connection is encrypted to whoever holds the key the
/// certificate names.
#[derive(Debug)]
struct AcceptAny(Arc<CryptoProvider>);

impl ServerCertVerifier for AcceptAny {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(
            message,
            cert,
            dss,
            &self.0.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(
            message,
            cert,
            dss,
            &self.0.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.0.signature_verification_algorithms.supported_schemes()
    }
}

/// A server's TLS terms under construction.
#[derive(Clone, Default)]
pub struct ServerTlsBuilder {
    identity: Option<IdentityPem>,
    client_anchors: Vec<CertificateDer<'static>>,
    client_auth: ClientAuth,
}

impl ServerTlsBuilder {
    pub fn new() -> ServerTlsBuilder {
        ServerTlsBuilder::default()
    }

    /// The server's identity: a PEM certificate chain and its PEM private
    /// key.
    pub fn set_identity_pem(&mut self, chain: &[u8], key: &[u8]) -> Result<(), TlsError> {
        let identity = IdentityPem {
            chain: chain.to_vec(),
            key: Zeroizing::new(key.to_vec()),
        };
        identity.parse()?;
        self.identity = Some(identity);
        Ok(())
    }

    /// Adds every certificate of `pem` as an anchor client certificates are
    /// verified against; returns how many.
    pub fn add_client_anchors_pem(&mut self, pem: &[u8]) -> Result<usize, TlsError> {
        let added = certificates(pem)?;
        roots(&added)?;
        let n = added.len();
        self.client_anchors.extend(added);
        Ok(n)
    }

    pub fn set_client_auth(&mut self, auth: ClientAuth) {
        self.client_auth = auth;
    }

    /// Builds the configuration; an identity is required, and so is an
    /// anchor when client certificates are asked for.
    pub fn build(&self) -> Result<Arc<ServerConfig>, TlsError> {
        let provider = provider();
        let identity = self
            .identity
            .as_ref()
            .ok_or_else(|| refused("a server needs an identity and none was set"))?;
        let (chain, key) = identity.parse()?;
        let versions = ServerConfig::builder_with_provider(Arc::clone(&provider))
            .with_safe_default_protocol_versions()
            .map_err(refused)?;
        let wants_cert = match self.client_auth {
            ClientAuth::None => versions.with_no_client_auth(),
            auth => {
                if self.client_anchors.is_empty() {
                    return Err(refused(
                        "verifying clients needs a trust anchor and none was added",
                    ));
                }
                let mut verifier = WebPkiClientVerifier::builder_with_provider(
                    Arc::new(roots(&self.client_anchors)?),
                    provider,
                );
                if auth == ClientAuth::Optional {
                    verifier = verifier.allow_unauthenticated();
                }
                versions.with_client_cert_verifier(verifier.build().map_err(refused)?)
            }
        };
        let config = wants_cert
            .with_single_cert(chain, key)
            .map_err(|e| refused(format!("the server identity was refused: {e}")))?;
        Ok(Arc::new(config))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustls::{ClientConnection, Connection, ServerConnection};

    /// A self-signed certificate for `name`: its PEM, and its key's.
    fn issue(name: &str) -> (String, String) {
        let issued =
            rcgen::generate_simple_self_signed(vec![name.to_owned()]).expect("a certificate");
        (issued.cert.pem(), issued.signing_key.serialize_pem())
    }

    /// Runs a TLS handshake between two configurations in memory, no socket.
    fn handshake(client: &ClientTls, name: &str, server: &Arc<ServerConfig>) -> Result<(), String> {
        let name = client
            .server_name
            .clone()
            .unwrap_or_else(|| ServerName::try_from(name.to_owned()).expect("a name"));
        let mut c = Connection::Client(
            ClientConnection::new(Arc::clone(&client.config), name).expect("a client"),
        );
        let mut s =
            Connection::Server(ServerConnection::new(Arc::clone(server)).expect("a server"));
        for _ in 0..16 {
            transfer(&mut c, &mut s)?;
            transfer(&mut s, &mut c)?;
            if !c.is_handshaking() && !s.is_handshaking() {
                return Ok(());
            }
        }
        Err("the handshake did not finish".to_owned())
    }

    /// Moves what `from` wants to send into `to`.
    fn transfer(from: &mut Connection, to: &mut Connection) -> Result<(), String> {
        let mut wire = Vec::new();
        while from.wants_write() {
            from.write_tls(&mut wire).map_err(|e| e.to_string())?;
        }
        let mut rest = wire.as_slice();
        while !rest.is_empty() {
            to.read_tls(&mut rest).map_err(|e| e.to_string())?;
            to.process_new_packets().map_err(|e| e.to_string())?;
        }
        Ok(())
    }

    fn server(name: &str) -> (Arc<ServerConfig>, String) {
        let (cert, key) = issue(name);
        let mut builder = ServerTlsBuilder::new();
        builder
            .set_identity_pem(cert.as_bytes(), key.as_bytes())
            .expect("an identity");
        (builder.build().expect("a server"), cert)
    }

    #[test]
    fn a_client_verifies_the_server_against_its_anchor() {
        let (server, cert) = server("localhost");
        let mut client = ClientTlsBuilder::new();
        assert_eq!(client.add_anchors_pem(cert.as_bytes()), Ok(1));
        let client = client.build().expect("a client");
        assert_eq!(handshake(&client, "localhost", &server), Ok(()));
    }

    #[test]
    fn a_client_refuses_a_server_the_anchor_does_not_vouch_for() {
        let (server, _) = server("localhost");
        let (other, _) = issue("localhost");
        let mut client = ClientTlsBuilder::new();
        client.add_anchors_pem(other.as_bytes()).expect("an anchor");
        let client = client.build().expect("a client");
        assert!(handshake(&client, "localhost", &server).is_err());
    }

    #[test]
    fn the_server_name_overrides_the_host_that_is_dialled() {
        let (server, cert) = server("db.internal");
        let mut client = ClientTlsBuilder::new();
        client.add_anchors_pem(cert.as_bytes()).expect("an anchor");
        let wrong = client.build().expect("a client");
        assert!(handshake(&wrong, "localhost", &server).is_err());

        client.set_server_name("db.internal").expect("a name");
        let right = client.build().expect("a client");
        assert_eq!(handshake(&right, "localhost", &server), Ok(()));
    }

    #[test]
    fn no_verification_accepts_any_certificate() {
        let (server, _) = server("localhost");
        let mut client = ClientTlsBuilder::new();
        client.set_verify(Verify::None);
        let client = client.build().expect("a client without anchors");
        assert_eq!(handshake(&client, "elsewhere", &server), Ok(()));
    }

    #[test]
    fn verification_without_an_anchor_is_refused_at_build() {
        let err = ClientTlsBuilder::new().build().err().expect("refused");
        assert!(err.to_string().contains("trust anchor"), "{err}");
    }

    #[test]
    fn material_that_is_not_pem_is_refused_when_it_is_added() {
        let mut client = ClientTlsBuilder::new();
        assert!(
            client
                .add_anchors_pem(b"-----BEGIN CERTIFICATE-----\n!!\n-----END CERTIFICATE-----\n")
                .is_err()
        );
        let (cert, _) = issue("localhost");
        assert!(
            client
                .set_identity_pem(cert.as_bytes(), b"not a key")
                .is_err()
        );
        assert!(client.set_identity_pem(b"", b"").is_err());
        assert!(client.set_server_name("not a name!").is_err());
        assert_eq!(client.add_anchors_pem(b"no certificate here"), Ok(0));
    }

    #[test]
    fn a_client_identity_is_presented_and_a_required_one_is_verified() {
        let (server_cert, server_key) = issue("localhost");
        let (client_cert, client_key) = issue("client");

        let mut server = ServerTlsBuilder::new();
        server
            .set_identity_pem(server_cert.as_bytes(), server_key.as_bytes())
            .expect("an identity");
        server.set_client_auth(ClientAuth::Required);
        assert!(
            server.build().is_err(),
            "required client certificates need an anchor"
        );
        server
            .add_client_anchors_pem(client_cert.as_bytes())
            .expect("an anchor");
        let server = server.build().expect("a server");

        let mut client = ClientTlsBuilder::new();
        client
            .add_anchors_pem(server_cert.as_bytes())
            .expect("an anchor");
        let without = client.build().expect("a client");
        assert!(handshake(&without, "localhost", &server).is_err());

        client
            .set_identity_pem(client_cert.as_bytes(), client_key.as_bytes())
            .expect("an identity");
        let with = client.build().expect("a client");
        assert_eq!(handshake(&with, "localhost", &server), Ok(()));
    }

    #[test]
    fn optional_client_authentication_admits_a_client_without_one() {
        let (cert, key) = issue("localhost");
        let (client_cert, _) = issue("client");
        let mut server = ServerTlsBuilder::new();
        server
            .set_identity_pem(cert.as_bytes(), key.as_bytes())
            .expect("an identity");
        server.set_client_auth(ClientAuth::Optional);
        server
            .add_client_anchors_pem(client_cert.as_bytes())
            .expect("an anchor");
        let server = server.build().expect("a server");
        let mut client = ClientTlsBuilder::new();
        client.add_anchors_pem(cert.as_bytes()).expect("an anchor");
        let client = client.build().expect("a client");
        assert_eq!(handshake(&client, "localhost", &server), Ok(()));
    }

    #[test]
    fn a_server_without_an_identity_is_refused() {
        assert!(ServerTlsBuilder::new().build().is_err());
    }
}
