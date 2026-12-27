//! #1267: the `MemoryDbService` server decodes a `CreateMemory` whose content is
//! at the payload bound.
//!
//! A valid `CreateMemory` carries a content of 4,194,304 bytes plus its other
//! fields, so it is above tonic's 4 MiB decode default. A server left at that
//! default answers `OUT_OF_RANGE` before any handler runs, so `write` settles
//! the job as REFUSED and the memory is never stored.
//!
//! The server is the real one, through `boot::server` under `clientAuth:
//! required`, with a pool that never connects. A decode refusal happens before
//! the handler and the caller gate, so a request that is decoded answers
//! anything but `OUT_OF_RANGE`. No database is needed.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

use rcgen::{
    BasicConstraints, CertificateParams, CertifiedIssuer, DnType, ExtendedKeyUsagePurpose, IsCa,
    KeyPair, KeyUsagePurpose,
};
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::codegen::http::uri::PathAndQuery;
use tonic::transport::{Certificate, Channel, ClientTlsConfig, Endpoint, Identity};
use tonic::{Code, Request};
use tonic_prost::ProstCodec;

use yadgar_memory_db::boot;
use yadgar_memory_db::pb::yadgar::common::v1::{Idempotency, Scope};
use yadgar_memory_db::pb::yadgar::memory::v1::{CreateMemoryRequest, CreateMemoryResponse, Memory};
use yadgar_memory_db::project_arm::ProjectArm;
use yadgar_memory_db::service::{MemoryDb, REQUEST_DECODE_LIMIT};

const PAYLOAD_BOUND: usize = 4_194_304;
const NAME: &str = "localhost";

const LIMIT_VARS: [(&str, &str); 5] = [
    ("LISTEN_MAX_CONCURRENT_STREAMS", "256"),
    ("LISTEN_KEEPALIVE_INTERVAL_SECS", "30"),
    ("LISTEN_KEEPALIVE_TIMEOUT_SECS", "10"),
    ("LISTEN_MAX_HEADER_LIST_BYTES", "16384"),
    ("LISTEN_MAX_CONNECTION_AGE_SECS", "1800"),
];

/// A temporary PEM file that deletes itself.
struct Pem(PathBuf);

impl Pem {
    fn new(test: &str, kind: &str, contents: &str) -> Self {
        let path = std::env::temp_dir().join(format!(
            "yadgar-memory-db-limits-{}-{test}-{kind}.pem",
            std::process::id()
        ));
        std::fs::write(&path, contents).unwrap();
        Self(path)
    }
}

impl Drop for Pem {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

/// Serve the real service under `clientAuth: required` and dial it with a
/// client certificate the same authority signed.
async fn channel(test: &str) -> (Channel, [Pem; 3]) {
    let ca_key = KeyPair::generate().unwrap();
    let mut ca_params = CertificateParams::new(Vec::<String>::new()).unwrap();
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    ca_params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
    ca_params
        .distinguished_name
        .push(DnType::CommonName, "yadgar-memory-db limits authority");
    let ca = CertifiedIssuer::self_signed(ca_params, ca_key).unwrap();

    let key = KeyPair::generate().unwrap();
    let mut params = CertificateParams::new(vec![NAME.to_string()]).unwrap();
    params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
    params.distinguished_name.push(DnType::CommonName, NAME);
    let cert = params.signed_by(&key, &ca).unwrap();

    let client_key = KeyPair::generate().unwrap();
    let mut client_params = CertificateParams::new(Vec::<String>::new()).unwrap();
    client_params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ClientAuth];
    client_params
        .distinguished_name
        .push(DnType::CommonName, "memory-caller");
    let client_cert = client_params.signed_by(&client_key, &ca).unwrap();

    let files = [
        Pem::new(test, "cert", &cert.pem()),
        Pem::new(test, "key", &key.serialize_pem()),
        Pem::new(test, "ca", &ca.pem()),
    ];
    let [c, k, a] = [0, 1, 2].map(|i| files[i].0.display().to_string());
    let tls = boot::listener(|name| match name {
        "LISTEN_TLS_ENABLED" => Some("1".to_string()),
        "LISTEN_TLS_CERT_FILE" => Some(c.clone()),
        "LISTEN_TLS_KEY_FILE" => Some(k.clone()),
        "LISTEN_TLS_CLIENT_AUTH" => Some("required".to_string()),
        "LISTEN_TLS_CLIENT_CA_FILE" => Some(a.clone()),
        _ => None,
    })
    .unwrap()
    .unwrap();
    let limits = boot::limits(|key| {
        LIMIT_VARS
            .iter()
            .find(|(name, _)| *name == key)
            .map(|(_, value)| (*value).to_string())
    })
    .unwrap();

    // A pool that never connects: a decoded request reaches the handler, which
    // fails fast on the scope or the pool; a refused one never gets there.
    let pool = sqlx::postgres::PgPoolOptions::new()
        .acquire_timeout(Duration::from_secs(2))
        .connect_lazy("postgres://unused:unused@127.0.0.1:1/unused")
        .unwrap();
    let listener = TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], 0)))
        .await
        .unwrap();
    let port = listener.local_addr().unwrap().port();
    let router = boot::server(Some(&tls), &limits)
        .unwrap()
        .add_service(MemoryDb::new(pool, ProjectArm::Off).into_server());
    tokio::spawn(async move {
        let _ = router
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await;
    });

    let client = ClientTlsConfig::new()
        .ca_certificate(Certificate::from_pem(ca.pem()))
        .identity(Identity::from_pem(
            client_cert.pem(),
            client_key.serialize_pem(),
        ))
        .domain_name(NAME);
    let channel = Endpoint::from_shared(format!("https://127.0.0.1:{port}"))
        .unwrap()
        .connect_timeout(Duration::from_secs(10))
        .tls_config(client)
        .unwrap()
        .connect()
        .await
        .expect("the handshake completes");
    (channel, files)
}

/// A `CreateMemory` with every envelope field set and a content of `len` bytes.
fn create(len: usize) -> CreateMemoryRequest {
    CreateMemoryRequest {
        idempotency: Some(Idempotency {
            key: "k".repeat(255),
        }),
        scope: Some(Scope {
            user_id: "u1".into(),
            project_id: "p1".into(),
            instance_id: "i1".into(),
            request_id: "r1".into(),
            ..Default::default()
        }),
        memory: Some(Memory {
            content: "a".repeat(len),
            tags: vec!["yadgar:tag:00000000-0000-7000-8000-000000000000".into(); 8],
            source_path: Some("p".repeat(1024)),
            provenance_agent: Some("agent".into()),
            ..Default::default()
        }),
    }
}

async fn create_code(ch: &Channel, req: CreateMemoryRequest) -> (Code, String) {
    let mut grpc = tonic::client::Grpc::new(ch.clone());
    grpc.ready().await.expect("ready");
    let path = PathAndQuery::from_static("/yadgar.memory.v1.MemoryDbService/CreateMemory");
    let codec: ProstCodec<CreateMemoryRequest, CreateMemoryResponse> = ProstCodec::default();
    match grpc.unary(Request::new(req), path, codec).await {
        Ok(_) => (Code::Ok, String::new()),
        Err(s) => (s.code(), s.message().to_string()),
    }
}

#[test]
fn the_limit_is_the_payload_bound_plus_the_envelope() {
    assert_eq!(REQUEST_DECODE_LIMIT, 4_194_304 + 65_536);
}

#[tokio::test]
async fn a_create_at_the_payload_bound_is_decoded() {
    let (ch, _files) = channel("create-bound").await;
    let req = create(PAYLOAD_BOUND);
    assert!(prost::Message::encoded_len(&req) > PAYLOAD_BOUND, "premise");
    let (code, message) = create_code(&ch, req).await;
    assert_ne!(code, Code::OutOfRange, "decode refused it: {message}");
}

#[tokio::test]
async fn a_create_above_the_limit_is_refused_as_too_large() {
    let (ch, _files) = channel("create-over").await;
    let (code, message) = create_code(&ch, create(REQUEST_DECODE_LIMIT)).await;
    assert_eq!(code, Code::OutOfRange, "{message}");
}
