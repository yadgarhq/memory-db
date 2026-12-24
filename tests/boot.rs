//! D7's engine check against real servers (M2, ADR-1638): PostgreSQL 17 passes,
//! a MariaDB server is refused naming the engine, and the boot log names no
//! required capability among `vector` and `fulltext-bm25`.

mod support;

use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use yadgar_memory_db::boot::{self, engine, BootError};
use yadgar_store::credentials::Secret;
use yadgar_store::pool::pg::{PgPoolConfig, PgSslMode};

/// `user, password, host, port, database` out of the test DSN, never printed:
/// it carries the credential.
fn parts() -> (String, String, String, u16, String) {
    let dsn = support::dsn();
    let rest = dsn
        .strip_prefix("postgres://")
        .expect("the PostgreSQL test DSN must start with postgres://");
    let (creds, host_port_db) = rest.split_once('@').expect("user:password@host");
    let (user, password) = creds.split_once(':').unwrap_or((creds, ""));
    let (host_port, db) = host_port_db.split_once('/').unwrap_or((host_port_db, ""));
    let (host, port) = host_port.split_once(':').expect("host:port");
    (
        user.to_string(),
        password.to_string(),
        host.to_string(),
        port.parse().expect("port"),
        db.split('?').next().unwrap_or(db).to_string(),
    )
}

fn config(host: &str, port: u16, database: &str, username: &str) -> PgPoolConfig {
    PgPoolConfig {
        host: host.to_string(),
        port,
        database: database.to_string(),
        username: username.to_string(),
        max_connections: 2,
        replicas: 1,
        engine_max_connections: 100,
        operator_reserve: 5,
        acquire_timeout: Duration::from_secs(5),
        idle_timeout: Duration::from_secs(60),
        max_lifetime: Duration::from_secs(60),
        ssl_mode: PgSslMode::Disable,
        ssl_root_cert: None,
    }
}

/// A MariaDB 11.8 server's first packet: the protocol-10 handshake a MariaDB
/// server sends on accept, before the client says anything.
fn mariadb_greeting() -> Vec<u8> {
    let mut payload = vec![0x0a];
    payload.extend_from_slice(b"11.8.3-MariaDB-ubu2404\0");
    payload.extend_from_slice(&42u32.to_le_bytes()); // thread id
    payload.extend_from_slice(b"abcdefgh\0"); // scramble, part 1
    payload.extend_from_slice(&0xf7feu16.to_le_bytes()); // capabilities, low
    payload.push(45); // utf8mb4_general_ci
    payload.extend_from_slice(&2u16.to_le_bytes()); // status
    payload.extend_from_slice(&0x81ffu16.to_le_bytes()); // capabilities, high
    payload.push(21); // auth plugin data length
    payload.extend_from_slice(&[0u8; 10]);
    payload.extend_from_slice(b"ijklmnopqrst\0"); // scramble, part 2
    payload.extend_from_slice(b"mysql_native_password\0");
    let len = payload.len() as u32;
    let mut packet = len.to_le_bytes()[..3].to_vec();
    packet.push(0); // sequence id
    packet.extend_from_slice(&payload);
    packet
}

/// A listener that answers every connection the way a MariaDB server does:
/// greet first, then read whatever the client sends.
async fn fake_mariadb() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let port = listener.local_addr().expect("addr").port();
    tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            tokio::spawn(async move {
                let _ = socket.write_all(&mariadb_greeting()).await;
                let mut sink = [0u8; 1024];
                while matches!(socket.read(&mut sink).await, Ok(n) if n > 0) {}
            });
        }
    });
    port
}

#[tokio::test]
async fn a_mariadb_server_is_refused_naming_the_engine() {
    let port = fake_mariadb().await;
    let err = engine::check(
        &config("127.0.0.1", port, "memory", "memory"),
        &Secret::new("unused".to_string()),
    )
    .await
    .expect_err("a MariaDB server must refuse the boot");

    assert!(matches!(err, BootError::NotPostgres { .. }), "{err:?}");
    let message = err.to_string();
    assert!(message.contains("PostgreSQL 17"), "{message}");
    assert!(message.contains("ADR-1638"), "{message}");
    assert!(message.contains("MariaDB"), "{message}");
}

/// The same refusal under `require`, where the client's first bytes are an
/// SSLRequest rather than a startup message.
#[tokio::test]
async fn a_mariadb_server_is_refused_under_require_too() {
    let port = fake_mariadb().await;
    let mut cfg = config("127.0.0.1", port, "memory", "memory");
    cfg.ssl_mode = PgSslMode::Require;
    let err = engine::check(&cfg, &Secret::new("unused".to_string()))
        .await
        .expect_err("a MariaDB server must refuse the boot");
    assert!(matches!(err, BootError::NotPostgres { .. }), "{err:?}");
}

/// Nothing listening is not a wrong engine: the refusal keeps sqlx's sentence.
#[tokio::test]
async fn a_closed_port_is_not_reported_as_a_wrong_engine() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let port = listener.local_addr().expect("addr").port();
    drop(listener);
    let err = engine::check(
        &config("127.0.0.1", port, "memory", "memory"),
        &Secret::new("unused".to_string()),
    )
    .await
    .expect_err("nothing listens");
    assert!(matches!(err, BootError::Engine { .. }), "{err:?}");
}

#[tokio::test]
async fn postgresql_17_without_extensions_passes_the_check() {
    let (user, password, host, port, db) = parts();
    let report = engine::check(&config(&host, port, &db, &user), &Secret::new(password))
        .await
        .expect("PostgreSQL 17 passes the engine check");
    report
        .satisfies(&engine::required())
        .expect("the required capabilities");
}

/// The boot log, from the real binary against the real server: the check
/// passes and the line names `transactions,row-locking`, neither `vector` nor
/// `fulltext-bm25`.
#[tokio::test]
async fn the_boot_log_names_no_extension_capability() {
    let name = "memory_db_boot_log";
    support::fresh_boot_database(name).await;
    let dir = std::env::temp_dir().join(format!("memory-db-boot-log-{}", std::process::id()));
    std::fs::create_dir_all(&dir).expect("dir");
    let password_file = dir.join("password");
    let vars = support::boot_cleartext_env(name, &password_file);

    let mut booted = support::Booted::start(&vars);
    let line = booted.wait_for_line("the engine check's line", support::BOOT_DEADLINE, |l| {
        l.contains("engine satisfies the required capabilities")
    });
    booted.wait_until_listening();
    booted.terminate();
    let _ = std::fs::remove_dir_all(&dir);

    assert!(line.contains("transactions,row-locking"), "{line}");
    assert!(!line.contains("vector"), "{line}");
    assert!(!line.contains("fulltext-bm25"), "{line}");
}

/// The engine check takes the pool's own options: a config the pool would
/// refuse is refused before the check connects.
#[test]
fn the_check_and_the_pool_share_one_description_of_the_connection() {
    let mut cfg = config("127.0.0.1", 1, "memory", "memory");
    cfg.ssl_mode = PgSslMode::VerifyCa;
    let err = boot::probe_connect_options(&cfg, &Secret::new("unused".to_string()))
        .expect_err("verify-ca is refused");
    assert!(matches!(err, BootError::PgPool(_)), "{err:?}");
}
