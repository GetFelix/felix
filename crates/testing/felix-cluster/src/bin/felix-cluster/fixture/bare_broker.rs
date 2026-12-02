//! A broker that answers `auth` and advertises none of the 0.8 baseline.
//!
//! A 0.8 client refuses an `auth_ok` that lacks the broker baseline, so a
//! client suite can use this to prove the client refuses a broker from before
//! the baseline and sends it nothing. It counts the commits, state reads, trims
//! and shard-named publishes it was sent so a suite can check none arrived.

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use anyhow::{Context, Result};
use bytes::{Bytes, BytesMut};
use felix_wire::{Frame, FrameHeader, Message};
use quinn::{ReadExactError, RecvStream, SendStream};

/// Never read past this, so a confused peer cannot make the fixture allocate.
const MAX_FRAME: usize = 1 << 20;

pub(crate) struct BareBroker {
    pub(crate) addr: SocketAddr,
    /// Certificate to add to the trust bundle, PEM.
    pub(crate) cert_pem: String,
    /// Commits, state reads, head trims and named-shard publishes received.
    pub(crate) requests: Arc<AtomicUsize>,
    task: tokio::task::JoinHandle<()>,
}

/// A client certificate and its key, PEM, issued by the CA a broker started
/// with [`BareBroker::start_requiring_client_cert`] trusts.
pub(crate) struct ClientCert {
    pub(crate) cert_pem: String,
    pub(crate) key_pem: String,
}

impl BareBroker {
    pub(crate) fn start() -> Result<Self> {
        let cert = rcgen::generate_simple_self_signed(vec!["localhost".to_string()])
            .context("certificate for the bare broker")?;
        let builder = tls_builder()?.with_no_client_auth();
        Self::serve(cert, builder, below_baseline_auth_ok())
    }

    /// A broker that refuses a client without a certificate from a CA of its
    /// own, as a real broker does under `FELIX_TLS_CLIENT_CA`. Returns a
    /// certificate that CA issued.
    pub(crate) fn start_requiring_client_cert() -> Result<(Self, ClientCert)> {
        let ca_key = rcgen::KeyPair::generate().context("client CA key")?;
        let mut ca_params =
            rcgen::CertificateParams::new(Vec::<String>::new()).context("client CA params")?;
        ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        let ca_cert = ca_params
            .self_signed(&ca_key)
            .context("self-sign client CA")?;
        let issuer = rcgen::Issuer::new(ca_params, ca_key);

        let key = rcgen::KeyPair::generate().context("client key")?;
        let cert = rcgen::CertificateParams::new(vec!["felix-client".to_string()])
            .context("client cert params")?
            .signed_by(&key, &issuer)
            .context("sign client cert")?;

        let mut trusted = rustls::RootCertStore::empty();
        trusted
            .add(ca_cert.der().clone())
            .context("trust the client CA")?;
        let verifier = rustls::server::WebPkiClientVerifier::builder_with_provider(
            Arc::new(trusted),
            Arc::new(rustls::crypto::aws_lc_rs::default_provider()),
        )
        .build()
        .context("client certificate verifier")?;

        let server_cert = rcgen::generate_simple_self_signed(vec!["localhost".to_string()])
            .context("certificate for the mTLS broker")?;
        let broker = Self::serve(
            server_cert,
            tls_builder()?.with_client_cert_verifier(verifier),
            felix_wire::baseline_auth_ok(),
        )?;
        Ok((
            broker,
            ClientCert {
                cert_pem: cert.pem(),
                key_pem: key.serialize_pem(),
            },
        ))
    }

    fn serve(
        cert: rcgen::CertifiedKey<rcgen::KeyPair>,
        builder: rustls::ConfigBuilder<rustls::ServerConfig, rustls::server::WantsServerCert>,
        auth_ok: Message,
    ) -> Result<Self> {
        let cert_pem = cert.cert.pem();
        let key = rustls::pki_types::PrivatePkcs8KeyDer::from(cert.signing_key.serialize_der());
        // No ALPN, like the client-facing role of a real broker.
        let tls = builder
            .with_single_cert(vec![cert.cert.der().clone()], key.into())
            .context("bare broker certificate")?;
        let config = quinn::ServerConfig::with_crypto(Arc::new(
            quinn::crypto::rustls::QuicServerConfig::try_from(tls).context("bare broker crypto")?,
        ));
        // The transport settings a real broker listens with (initial MTU,
        // stream limits), so the client's tuned handshake works against it.
        let server = felix_transport::QuicServer::bind(
            "127.0.0.1:0".parse()?,
            config,
            felix_transport::TransportConfig::default(),
        )
        .context("bind the bare broker")?;
        let addr = server.local_addr()?;
        let requests = Arc::new(AtomicUsize::new(0));
        let counted = Arc::clone(&requests);
        let task = tokio::spawn(async move {
            while let Some(incoming) = server.accept_incoming().await {
                let counted = Arc::clone(&counted);
                let auth_ok = auth_ok.clone();
                tokio::spawn(async move {
                    let Ok(connection) = incoming.accept().await else {
                        return;
                    };
                    while let Ok((send, recv)) = connection.accept_bi().await {
                        tokio::spawn(serve_stream(
                            send,
                            recv,
                            Arc::clone(&counted),
                            auth_ok.clone(),
                        ));
                    }
                });
            }
        });
        Ok(Self {
            addr,
            cert_pem,
            requests,
            task,
        })
    }
}

/// An `auth_ok` that advertises nothing, as a broker from before the baseline.
fn below_baseline_auth_ok() -> Message {
    Message::AuthOk {
        server_flags: felix_wire::ORIGINAL_V1_FLAGS,
        server_features: None,
        server_features_hi: None,
        server_flags_ext: None,
        listener_ports: None,
        publish_window: None,
    }
}

fn tls_builder() -> Result<rustls::ConfigBuilder<rustls::ServerConfig, rustls::WantsVerifier>> {
    rustls::ServerConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_protocol_versions(&[&rustls::version::TLS13])
    .context("bare broker protocol versions")
}

impl Drop for BareBroker {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn serve_stream(
    mut send: SendStream,
    mut recv: RecvStream,
    requests: Arc<AtomicUsize>,
    auth_ok: Message,
) -> Result<()> {
    while let Some(frame) = read_frame(&mut recv).await? {
        if frame.header.flags & felix_wire::FLAG_BINARY_PUBLISH_BATCH != 0 {
            if named_shard(&frame) {
                requests.fetch_add(1, Ordering::SeqCst);
            }
            continue;
        }
        let Ok(message) = Message::decode(frame) else {
            continue;
        };
        match message {
            Message::Auth { .. } => {
                let frame = auth_ok.encode().context("encode auth_ok")?;
                send.write_all(&frame.encode()).await?;
            }
            Message::Commit { .. } | Message::StateGet { .. } | Message::TrimBefore { .. } => {
                requests.fetch_add(1, Ordering::SeqCst);
            }
            _ => {}
        }
    }
    Ok(())
}

/// A binary publish batch that names its shard.
fn named_shard(frame: &Frame) -> bool {
    let shard = if frame.header.flags & felix_wire::FLAG_BINARY_PUBLISH_ACKED != 0 {
        felix_wire::binary::decode_acked_publish_batch(frame).map(|acked| acked.batch.shard)
    } else {
        felix_wire::binary::decode_publish_batch(frame).map(|batch| batch.shard)
    };
    matches!(shard, Ok(Some(_)))
}

async fn read_frame(recv: &mut RecvStream) -> Result<Option<Frame>> {
    let mut header_bytes = [0u8; FrameHeader::LEN];
    match recv.read_exact(&mut header_bytes).await {
        Ok(()) => {}
        Err(ReadExactError::FinishedEarly(_)) => return Ok(None),
        Err(ReadExactError::ReadError(err)) => return Err(err.into()),
    }
    let header = FrameHeader::decode_allowing_unknown_flags(Bytes::copy_from_slice(&header_bytes))
        .context("decode frame header")?;
    let length = usize::try_from(header.length).context("frame length")?;
    anyhow::ensure!(length <= MAX_FRAME, "frame of {length} bytes");
    let mut payload = BytesMut::zeroed(length);
    recv.read_exact(&mut payload)
        .await
        .context("read frame payload")?;
    Ok(Some(Frame {
        header,
        payload: payload.freeze(),
    }))
}

#[cfg(test)]
mod tests;
