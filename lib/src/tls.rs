//! Certificates and the TLS configuration of each transport.

use std::sync::Arc;

use rustls::{
    ServerConfig,
    pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer, pem::PemObject},
};

pub struct Identity {
    chain: Vec<CertificateDer<'static>>,
    key: PrivateKeyDer<'static>,
}

pub struct Tls {
    /* HTTP/2 and HTTP/1.1, over TCP */
    pub tcp: Arc<ServerConfig>,
    /* HTTP/3, over QUIC */
    pub quic: quinn::ServerConfig,
}

impl Identity {
    /// PEM files: the certificate followed by its intermediates, and the private key.
    pub fn load(cert: &str, key: &str) -> Result<Self, String> {
        let chain = CertificateDer::pem_file_iter(cert)
            .and_then(|certs| certs.collect::<Result<Vec<_>, _>>())
            .map_err(|error| format!("Can't read the certificate `{cert}`: {error}"))?;
        if chain.is_empty() { return Err(format!("There is no certificate in `{cert}`")); }

        let key = PrivateKeyDer::from_pem_file(key)
            .map_err(|error| format!("Can't read the private key `{key}`: {error}"))?;
        Ok(Self { chain, key })
    }

    /// For development: made now, valid for this machine and trusted by nobody.
    pub fn self_signed() -> Result<Self, String> {
        let names = ["localhost", "127.0.0.1", "::1"].map(String::from).to_vec();
        let made = rcgen::generate_simple_self_signed(names).map_err(|error| error.to_string())?;
        Ok(Self {
            chain: vec![made.cert.der().clone()],
            key: PrivatePkcs8KeyDer::from(made.signing_key.serialize_der()).into(),
        })
    }

    #[cfg(test)]
    pub fn root(&self) -> CertificateDer<'static> {
        self.chain[0].clone()
    }

    fn config(
        &self,
        versions: &[&'static rustls::SupportedProtocolVersion],
        alpn: &[&[u8]],
    ) -> Result<ServerConfig, String> {
        // The provider is explicit: the process-wide one belongs to the program. aws-lc also
        // has the post-quantum key exchange (X25519MLKEM768).
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let mut config = ServerConfig::builder_with_provider(provider)
            .with_protocol_versions(versions)
            .map_err(|error| error.to_string())?
            .with_no_client_auth()
            .with_single_cert(self.chain.clone(), self.key.clone_key())
            .map_err(|error| format!("Certificate and private key refused: {error}"))?;
        config.alpn_protocols = alpn.iter().map(|name| name.to_vec()).collect();
        Ok(config)
    }

    pub fn build(&self) -> Result<Tls, String> {
        let tcp = self.config(
            &[&rustls::version::TLS13, &rustls::version::TLS12],
            &[b"h2", b"http/1.1"],
        )?;

        // QUIC only exists with TLS 1.3. 0-RTT stays off: its requests can be replayed.
        let quic = self.config(&[&rustls::version::TLS13], &[b"h3"])?;
        let quic = quinn::crypto::rustls::QuicServerConfig::try_from(quic)
            .map_err(|error| error.to_string())?;

        let mut quic = quinn::ServerConfig::with_crypto(Arc::new(quic));
        let mut transport = quinn::TransportConfig::default();
        transport.keep_alive_interval(Some(std::time::Duration::from_secs(10)));
        quic.transport_config(Arc::new(transport));

        Ok(Tls { tcp: Arc::new(tcp), quic })
    }
}
