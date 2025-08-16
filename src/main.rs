mod server;
mod utils;

use quinn::crypto::rustls::QuicClientConfig;
use quinn::ClientConfig;
use quinn::Endpoint;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::str::FromStr;
use std::time::Instant;
use tokio::io::AsyncWriteExt;
use url::Url;
use utils::create_server_endpoint;

use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified};
use rustls::crypto::{ring::default_provider, CryptoProvider};
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use rustls::{crypto, DigitallySignedStruct, Error, SignatureScheme};
use std::sync::Arc;
use tokio::task;

#[derive(Debug)]
struct SkipServerVerification(Arc<CryptoProvider>);

impl SkipServerVerification {
    fn new() -> Arc<Self> {
        Arc::new(Self(Arc::new(default_provider())))
    }
}
impl rustls::client::danger::ServerCertVerifier for SkipServerVerification {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        crypto::verify_tls12_signature(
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
    ) -> Result<HandshakeSignatureValid, Error> {
        crypto::verify_tls13_signature(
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

use server::ServerOptionsBuilder;

#[tokio::main]
async fn main() {
    rustls::crypto::ring::default_provider()
        .install_default()
        .expect("Failed to install rustls crypto provider");

    // Build server options
    let server = Arc::new(
        ServerOptionsBuilder::new()
            .listen_address(Some(Ipv4Addr::LOCALHOST), 5000) // QUIC listens on 127.0.0.1:5000
            .connection_limit(100)
            .stateless_reload(false)
            .build()
            .expect("Failed to build server options"),
    );

    println!("QUIC server listening on {}", server.listen_address);

    // 🔹 Run server in background task
    let server_task = {
        let server = Arc::clone(&server);
        tokio::spawn(async move {
            server.run();
        })
    };

    // 🔹 Client loop
    loop {
        let url = Url::from_str("https://localhost:5000/Cargo.toml").unwrap();
        let mut endpoint =
            Endpoint::client(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)).unwrap();

        endpoint.set_default_client_config(ClientConfig::new(Arc::new(
            QuicClientConfig::try_from(
                rustls::ClientConfig::builder()
                    .dangerous()
                    .with_custom_certificate_verifier(SkipServerVerification::new())
                    .with_no_client_auth(),
            )
            .unwrap(),
        )));

        // connect to server
        let connection = endpoint
            .connect(server.listen_address, "localhost")
            .unwrap()
            .await
            .unwrap();

        let (mut send, mut recv) = connection.open_bi().await.unwrap();

        // Send request
        let request = format!("GET {}\r\n", url.path());
        send.write_all(request.as_bytes()).await.unwrap();
        send.finish().unwrap();
        let mut response = Vec::new();
        // Save respons

        let mut buf = vec![0u8; 4096];
        while let Some(n) = recv.read(&mut buf).await.unwrap() {
            response.extend_from_slice(&buf[..n]);
        }

        match std::str::from_utf8(&response) {
            Ok(text) => println!("[client] file saved as {:?}", text),
            Err(_) => println!("[client] received {} bytes (binary data)", response.len()),
        }

        tokio::time::sleep(std::time::Duration::from_secs(10)).await;
    }

    // Wait for server task (won’t really end)
    let _ = server_task.await;
}
