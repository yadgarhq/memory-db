use super::*;
use std::path::Path;
use std::time::Duration;
use yadgar_store::pool::pg::PgSslMode;

/// An environment stating only what a test cares about.
fn env_of<'a>(pairs: &'a [(&'a str, &'a str)]) -> impl Fn(&str) -> Option<String> + 'a {
    move |key| {
        pairs
            .iter()
            .find(|(k, _)| *k == key)
            .map(|(_, v)| v.to_string())
    }
}

/// EVERY KNOB `pool_config` REQUIRES, WITH THE VALUE THE CHART WOULD RENDER.
///
/// There is no such thing as a partial environment for this function, which is
/// the whole of ADR-0569 restated as a fixture.
///
/// THE VALUES ARE SENTINELS, not plausible ones. Nothing in this module, in
/// `store`, or in sqlx would arrive at `engine.example.invalid`, port 15432
/// or `verify-full` on its own — so a field carrying one of these got it from
/// the lookup rather than from a fallback somebody left behind. The chart's
/// shipped values (`5432`, `memory`, `3`, `100`, `require`) are deliberately
/// absent from this list: a fixture repeating them could not tell a read from
/// a leftover default.
const RENDERED: [(&str, &str); 12] = [
    ("DB_HOST", "engine.example.invalid"),
    ("DB_PORT", "15432"),
    ("DB_NAME", "memory_fixture"),
    ("DB_USER", "memory_fixture_user"),
    ("DB_MAX_CONNECTIONS", "4"),
    ("REPLICAS", "3"),
    ("DB_ENGINE_MAX_CONNECTIONS", "137"),
    ("DB_ENGINE_OPERATOR_RESERVE", "9"),
    ("DB_ACQUIRE_TIMEOUT_SECONDS", "11"),
    ("DB_IDLE_TIMEOUT_SECONDS", "733"),
    ("DB_MAX_LIFETIME_SECONDS", "2100"),
    ("DB_SSL_MODE", "verify-full"),
];

/// The rendered environment, with `overrides` winning over it.
fn env_with<'a>(overrides: &'a [(&'a str, &'a str)]) -> impl Fn(&str) -> Option<String> + 'a {
    move |key| {
        overrides
            .iter()
            .chain(RENDERED.iter())
            .find(|(k, _)| *k == key)
            .map(|(_, v)| v.to_string())
    }
}

/// The rendered environment with ONE knob deleted — an unrendered variable.
fn env_without(omitted: &str) -> impl Fn(&str) -> Option<String> + '_ {
    move |key| {
        if key == omitted {
            return None;
        }
        RENDERED
            .iter()
            .find(|(k, _)| *k == key)
            .map(|(_, v)| v.to_string())
    }
}

/// `verify-full` throughout, and never `require`: `require` is what the chart
/// ships, so an implementation that ignored the configuration would pass a test
/// fixed on it.
fn config_with(mode: PgSslMode) -> PgPoolConfig {
    PgPoolConfig {
        host: "engine.example.invalid".to_string(),
        port: 15432,
        database: "memory_fixture".to_string(),
        username: "memory_fixture_user".to_string(),
        max_connections: 4,
        replicas: 2,
        engine_max_connections: 100,
        operator_reserve: 5,
        acquire_timeout: Duration::from_secs(12),
        idle_timeout: Duration::from_secs(600),
        max_lifetime: Duration::from_secs(1800),
        ssl_mode: mode,
        ssl_root_cert: None,
    }
}

#[test]
fn the_probe_connects_with_the_configured_mode_not_a_mode_of_its_own() {
    let config = config_with(PgSslMode::VerifyFull);
    let options =
        probe_connect_options(&config, &Secret::new("fixture".to_string())).expect("options");

    // A check that described its connection itself — hardcoding `require`,
    // or falling back to sqlx's `prefer` — is the defect this pins.
    assert!(
        matches!(options.get_ssl_mode(), PgSslMode::VerifyFull),
        "the engine check did not take the configured sslmode"
    );

    // NO DSN in any message: an assert that interpolates one puts a username
    // into CI output.
    assert_eq!(options.get_host(), "engine.example.invalid");
    assert_eq!(options.get_port(), 15432);
    assert_eq!(options.get_username(), "memory_fixture_user");
    assert_eq!(options.get_database(), Some("memory_fixture"));
}

#[test]
fn certificate_verification_is_reachable_from_the_environment() {
    let config = pool_config(env_with(&[("DB_SSL_MODE", "verify-full")])).expect("config");
    assert!(matches!(config.ssl_mode, PgSslMode::VerifyFull));

    // The underscore spelling an operator may write parses to the same mode.
    let config = pool_config(env_with(&[("DB_SSL_MODE", "VERIFY_FULL")])).expect("config");
    assert!(matches!(config.ssl_mode, PgSslMode::VerifyFull));

    // `verify-ca` still PARSES: `store` refuses it when a connection is built,
    // not when a value is read. The refusal has its own test below.
    let config = pool_config(env_with(&[("DB_SSL_MODE", "verify-ca")])).expect("config");
    assert!(matches!(config.ssl_mode, PgSslMode::VerifyCa));
}

#[test]
fn verify_ca_is_refused_when_the_connection_options_are_built() {
    // `verify-ca` NAMES A CHECK NOTHING PERFORMS: sqlx skips the hostname
    // check for every mode but `verify-full`, over a trust store seeded with
    // the public web roots. The engine check is the caller this pins: it
    // connects before the pool exists, so a refusal that lived only in the
    // pool's `connect` would let it connect first.
    let config = config_with(PgSslMode::VerifyCa);
    let err = probe_connect_options(&config, &Secret::new("fixture".to_string()))
        .expect_err("verify-ca must be refused before any connection is opened");

    assert!(
        matches!(
            err,
            BootError::PgPool(PgPoolError::SslModeCannotVerify { .. })
        ),
        "{err}"
    );
    let message = err.to_string();
    assert!(
        message.contains("verify-full"),
        "the refusal must name the mode that does bind the engine's identity: {message}"
    );
}

/// A SENTINEL: nothing in this module or in `store` could produce this path,
/// so a test that sees it saw it travel from the environment.
const SENTINEL_CA: &str = "/etc/yadgar/pangolin-7c21/engine-authority.pem";

#[test]
fn the_configured_certificate_authority_reaches_the_pool() {
    let config = pool_config(env_with(&[("DB_SSL_CA_FILE", SENTINEL_CA)])).expect("config");

    assert_eq!(
        config.ssl_root_cert.as_deref(),
        Some(Path::new(SENTINEL_CA)),
        "the configured authority did not reach the pool configuration"
    );
}

#[test]
fn an_unset_or_empty_authority_is_no_authority_rather_than_an_empty_path() {
    // UNSET is the shipped deployment and must stay `None`.
    assert_eq!(
        pool_config(env_with(&[])).expect("config").ssl_root_cert,
        None
    );

    // EMPTY is the same statement written by a chart: Helm renders an unset
    // value as "".
    for value in ["", " ", "\t", "\n"] {
        assert_eq!(
            pool_config(env_with(&[("DB_SSL_CA_FILE", value)]))
                .expect("config")
                .ssl_root_cert,
            None,
            "{value:?} must mean no authority, not an unopenable path"
        );
    }
}

#[test]
fn an_unrecognised_ssl_mode_refuses_the_boot_rather_than_falling_back() {
    // `required` is MariaDB's spelling, which tag-db's chart ships. A chart
    // copied without translating it must refuse, not fall back.
    for value in ["yes", "required", "verify_identity"] {
        let err = pool_config(env_with(&[("DB_SSL_MODE", value)]))
            .expect_err("an unrecognised mode must refuse the boot");
        assert!(
            matches!(err, BootError::PgPool(PgPoolError::UnknownSslMode { .. })),
            "{value}: {err}"
        );
    }
}

/// SENTINELS for the listener's configuration: nothing in this module could
/// produce either path, so a test that sees one saw it travel from the
/// lookup.
const SENTINEL_CERT: &str = "/etc/yadgar/pangolin-7c21/serving.crt";
const SENTINEL_KEY: &str = "/etc/yadgar/pangolin-7c21/serving.key";

/// THERE IS NO DEFAULT FOR THE LISTENER (ADR-0845). The transport is
/// `yadgar_lifecycle::serve_tls` since B-U5, so these cases prove this
/// module's WIRING of it — the `LISTEN` prefix and the `tls` chart key — and
/// `tests/serve_tls.rs` proves the handshakes. Absent and empty are ONE case
/// in lifecycle (`EnabledMissing`): a value Helm rendered as `""` is as
/// unstated as one it did not render.
#[test]
fn an_unset_or_empty_listen_tls_enabled_refuses_the_boot() {
    for vars in [
        &[("LISTEN_TLS_CLIENT_AUTH", "off")][..],
        &[
            ("LISTEN_TLS_ENABLED", ""),
            ("LISTEN_TLS_CLIENT_AUTH", "off"),
        ][..],
    ] {
        let err = listener(env_of(vars)).unwrap_err();
        assert!(
            matches!(err, ServeTlsError::EnabledMissing { .. }),
            "an absent or empty LISTEN_TLS_ENABLED must refuse as missing"
        );
        let message = err.to_string();
        assert!(
            message.contains("LISTEN_TLS_ENABLED"),
            "must name the variable"
        );
        assert!(
            message.contains("`tls.enabled`"),
            "must name the chart key too"
        );
    }
}

/// An EXPLICIT `"0"` is the revert lever: TLS stated off, as against unstated.
/// A certificate left configured beside it does not enable anything — that is
/// how the cut-over gets reverted without deleting the Secret reference.
#[test]
fn an_explicit_off_still_serves_cleartext() {
    let vars = [
        ("LISTEN_TLS_ENABLED", "0"),
        ("LISTEN_TLS_CLIENT_AUTH", "off"),
        ("LISTEN_TLS_CERT_FILE", SENTINEL_CERT),
        ("LISTEN_TLS_KEY_FILE", SENTINEL_KEY),
    ];
    assert_eq!(listener(env_of(&vars)).unwrap(), None);
}

/// Anything but "1" or "0" is refused rather than silently read as off — the
/// same parse `DB_SSL_MODE`'s predecessor got wrong, and the reason it is
/// spelled out rather than inferred.
#[test]
fn only_exactly_one_or_zero_are_recognised() {
    for value in ["false", "no", "true", "yes", "2"] {
        let vars = [
            ("LISTEN_TLS_ENABLED", value),
            ("LISTEN_TLS_CLIENT_AUTH", "off"),
        ];
        let err = listener(env_of(&vars)).unwrap_err();
        assert!(
            matches!(err, ServeTlsError::EnabledInvalid { .. }),
            "a value other than 1 or 0 must be refused as invalid, not read as off"
        );
        let message = err.to_string();
        assert!(
            message.contains("LISTEN_TLS_ENABLED"),
            "must name the variable"
        );
        assert!(
            message.contains("`tls.enabled`"),
            "must name the chart key too"
        );
    }
}

/// THE FAILURE THAT MUST NOT DEGRADE. Asking for TLS and naming neither file
/// is a deployment mistake, and the answer to it is an error rather than a
/// plaintext listener. The message names the half that is missing, and the
/// chart key (`tls.certSecret`) that supplies both.
#[test]
fn asking_the_listener_for_tls_without_the_files_is_an_error() {
    for (present, absent) in [
        (
            ("LISTEN_TLS_KEY_FILE", SENTINEL_KEY),
            "LISTEN_TLS_CERT_FILE",
        ),
        (
            ("LISTEN_TLS_CERT_FILE", SENTINEL_CERT),
            "LISTEN_TLS_KEY_FILE",
        ),
    ] {
        let vars = [
            ("LISTEN_TLS_ENABLED", "1"),
            ("LISTEN_TLS_CLIENT_AUTH", "off"),
            present,
        ];
        let err = listener(env_of(&vars)).unwrap_err();
        assert!(
            matches!(err, ServeTlsError::NoServingFile { .. }),
            "a missing serving file must be refused, not silently downgraded"
        );
        let message = err.to_string();
        assert!(message.contains(absent), "must name the missing variable");
        assert!(
            message.contains("`tls.certSecret`"),
            "must name the chart key"
        );
    }
}

/// Both paths reach the settings, proved with names the module could not
/// have chosen for itself.
#[test]
fn the_certificate_and_the_key_both_arrive() {
    let vars = [
        ("LISTEN_TLS_ENABLED", "1"),
        ("LISTEN_TLS_CLIENT_AUTH", "off"),
        ("LISTEN_TLS_CERT_FILE", SENTINEL_CERT),
        ("LISTEN_TLS_KEY_FILE", SENTINEL_KEY),
    ];
    let tls = listener(env_of(&vars))
        .unwrap()
        .expect("a flag, a certificate and a key enable TLS");
    assert_eq!(tls.cert_file(), Path::new(SENTINEL_CERT));
    assert_eq!(tls.key_file(), Path::new(SENTINEL_KEY));
    assert_eq!(tls.client_auth(), ClientAuth::Off);
}

/// The two directions cannot configure each other. `DB_SSL_MODE` decides how
/// this module reaches its ENGINE and says nothing about what it serves, and
/// a bare `TLS_ENABLED` belongs to neither.
#[test]
fn the_engines_transport_does_not_configure_the_listener() {
    let vars = [
        ("DB_SSL_MODE", "verify-full"),
        // THE LISTENER'S OWN KEYS, EXPLICITLY OFF — both required (ADR-0845,
        // ADR-0854), and set here so the case below tests only what it claims
        // to: that the BARE, unprefixed keys next to them are not read as
        // LISTEN's.
        ("LISTEN_TLS_ENABLED", "0"),
        ("LISTEN_TLS_CLIENT_AUTH", "off"),
        ("TLS_ENABLED", "1"),
        ("TLS_CERT_FILE", SENTINEL_CERT),
        ("TLS_CLIENT_AUTH", "required"),
    ];
    assert_eq!(listener(env_of(&vars)).unwrap(), None);
}

/// THE PROPERTY THAT USED TO BE CALLED "the default encrypts", now that
/// there is no default to name.
///
/// What it guarded was never the value `require` — it was that an
/// unconfigured deployment could not silently arrive at `Preferred`, which
/// sqlx documents as falling back to an unencrypted connection. That
/// guarantee is STRUCTURAL now rather than a value: an environment naming no
/// mode does not reach `parse_ssl_mode` at all, it refuses the boot and names
/// DB_SSL_MODE. A default of `required` was the WEAKER form of the same
/// promise, because it also silently overrode an operator who meant to set a
/// mode and mistyped the variable's name.
#[test]
fn an_unset_ssl_mode_refuses_the_boot_rather_than_encrypting_by_default() {
    let err = pool_config(env_without(SSL_MODE_KEY))
        .expect_err("an unset ssl-mode must refuse the boot, not fall back to a value");

    let message = err.to_string();
    assert!(matches!(err, BootError::MissingKnob(_)), "{message}");
    assert!(message.contains(SSL_MODE_KEY), "{message}");

    // And the mode still travels when it IS named, so the refusal above is
    // not simply this function having stopped reading the variable.
    let config = pool_config(env_with(&[("DB_SSL_MODE", "require")])).expect("config");
    assert!(matches!(config.ssl_mode, PgSslMode::Require), "{err}");
}

/// EVERY KNOB IS PROVED REQUIRED, ONE AT A TIME.
///
/// A single test on one variable would pass while seven others kept a
/// fallback nobody could see, so the loop is the assertion. The refusal has
/// to NAME the knob: three of these are numbers, and an empty or absent
/// number that reached `.parse()` would produce a `ParseIntError` saying
/// "cannot parse integer from empty string" and naming nothing at all — the
/// operator would learn only that some value was unreadable.
#[test]
fn every_rendered_knob_is_required_and_the_refusal_names_it() {
    for (key, _) in RENDERED {
        let err = pool_config(env_without(key)).err().unwrap_or_else(|| {
            panic!("{key} is not required: pool_config built a configuration without it")
        });

        let message = err.to_string();
        assert!(
            matches!(err, BootError::MissingKnob(_)),
            "{key} refused, but not as a missing knob: {message}"
        );
        assert!(
            message.contains(key),
            "the refusal must name the knob it wants; {key} produced: {message}"
        );
    }
}

/// **THE CASE THAT DISCRIMINATES.** Helm renders an unset value as `""`, so a
/// nulled chart value arrives as set-but-empty rather than as absent. An
/// implementation collapsing the two into one branch is a defect this estate
/// found three separate times in one week, so the two messages are asserted
/// to DIFFER rather than merely to exist.
#[test]
fn an_empty_knob_refuses_with_a_message_of_its_own() {
    for (key, _) in RENDERED {
        let empty = pool_config(env_with(&[(key, "")]))
            .expect_err("an empty knob must refuse the boot")
            .to_string();
        let absent = pool_config(env_without(key))
            .expect_err("an absent knob must refuse the boot")
            .to_string();

        assert!(
            empty.contains(key),
            "the empty refusal must name {key}: {empty}"
        );
        assert!(empty.contains("set but EMPTY"), "{empty}");
        assert!(absent.contains("NOT SET"), "{absent}");
        assert_ne!(
            empty, absent,
            "{key}: empty and absent must not share one message"
        );
    }
}

/// THE EMPTY PATH MUST NAME THE CHART KEY TOO, not only the variable
/// (ADR-0569, card C-DB2) — the loop above has no chart key to check
/// against, so it only proves the variable is named. These four do both.
///
/// MUTATION: `env_required_named`'s `map_err` appends the chart-key
/// sentence to WHATEVER `env_required` returns, empty or absent alike.
/// Special-casing it to skip the append when the sentence contains "set but
/// EMPTY" (i.e. only appending on the absent path) turns every case here
/// red, while leaving `every_rendered_knob_is_required_and_the_refusal_
/// names_it` — which only exercises the absent path — green. That is
/// exactly the gap this test exists to close: a refusal that names the
/// chart key when a value is MISSING but not when it is EMPTY would still
/// pass every other test in this module.
#[test]
fn an_empty_new_pool_knob_names_the_chart_key_too() {
    let cases = [
        ("DB_ENGINE_OPERATOR_RESERVE", OPERATOR_RESERVE_CHART_KEY),
        ("DB_ACQUIRE_TIMEOUT_SECONDS", ACQUIRE_TIMEOUT_CHART_KEY),
        ("DB_IDLE_TIMEOUT_SECONDS", IDLE_TIMEOUT_CHART_KEY),
        ("DB_MAX_LIFETIME_SECONDS", MAX_LIFETIME_CHART_KEY),
    ];
    for (key, chart_key) in cases {
        let empty = pool_config(env_with(&[(key, "")]))
            .expect_err("an empty knob must refuse the boot")
            .to_string();
        assert!(
            empty.contains(chart_key),
            "{key}: the empty refusal must name the chart key too, not only the variable: {empty}"
        );
    }
}

/// AN UNPARSABLE VALUE IS A THIRD SHAPE, neither absent nor empty — a value
/// that is THERE and is simply not a whole number. `Int(#[from]
/// ParseIntError)` used to carry this with no key and no chart key at all,
/// so an operator reading a crash loop learned only that SOME number was
/// unreadable. Every one of the eight parsed knobs gets its own case,
/// because each has its own chart key and a shared assertion over all eight
/// would not prove any one of them is named correctly.
///
/// MUTATION: reverting `env_parsed`'s `raw.parse().map_err(..)` to a bare
/// `.parse()?` (which needs `Int(#[from] ParseIntError)` restored on
/// [`BootError`] to compile at all) turns every case here red, because the
/// message would then name neither the key nor the chart key.
#[test]
fn an_unparsable_numeric_knob_names_the_variable_and_the_chart_key() {
    let cases = [
        ("DB_PORT", PORT_CHART_KEY),
        ("DB_MAX_CONNECTIONS", MAX_CONNECTIONS_CHART_KEY),
        ("REPLICAS", REPLICAS_CHART_KEY),
        (
            "DB_ENGINE_MAX_CONNECTIONS",
            ENGINE_MAX_CONNECTIONS_CHART_KEY,
        ),
        ("DB_ENGINE_OPERATOR_RESERVE", OPERATOR_RESERVE_CHART_KEY),
        ("DB_ACQUIRE_TIMEOUT_SECONDS", ACQUIRE_TIMEOUT_CHART_KEY),
        ("DB_IDLE_TIMEOUT_SECONDS", IDLE_TIMEOUT_CHART_KEY),
        ("DB_MAX_LIFETIME_SECONDS", MAX_LIFETIME_CHART_KEY),
    ];
    for (key, chart_key) in cases {
        let err = pool_config(env_with(&[(key, "abc")]))
            .expect_err("a non-numeric value must refuse the boot");
        assert!(
            matches!(err, BootError::Unparsable { .. }),
            "{key} refused, but not as Unparsable: {err}"
        );
        let message = err.to_string();
        assert!(
            message.contains(key),
            "{key}: must name the variable: {message}"
        );
        assert!(
            message.contains(chart_key),
            "{key}: must name the chart key: {message}"
        );
        assert!(
            message.contains("abc"),
            "{key}: must show the value that could not be read: {message}"
        );
    }
}

/// The case a naive test omits, and the only one that proves a value is USED.
/// A test asserting only that `pool_config` SUCCEEDS passes just as happily
/// with a compiled-in default still sitting behind every read.
///
/// The fixture holds none of the seven values this function used to default
/// to, so each assertion below fails if any one of them came back. The four
/// C-DB2 fields get the same proof against `store`'s own former defaults
/// (30s, 600s, 1800s, `5`), which `pool_config` never read from in the first
/// place — they lived in `yadgar-store`, not here.
#[test]
fn every_rendered_value_reaches_the_pool_configuration_verbatim() {
    let config = pool_config(env_with(&[])).expect("config");

    assert_eq!(config.host, "engine.example.invalid");
    assert_eq!(config.port, 15432);
    assert_eq!(config.database, "memory_fixture");
    assert_eq!(config.username, "memory_fixture_user");
    assert_eq!(config.max_connections, 4);
    assert_eq!(config.replicas, 3);
    assert_eq!(config.engine_max_connections, 137);
    assert_eq!(config.operator_reserve, 9);
    assert_eq!(config.acquire_timeout, Duration::from_secs(11));
    assert_eq!(config.idle_timeout, Duration::from_secs(733));
    assert_eq!(config.max_lifetime, Duration::from_secs(2100));
    assert!(matches!(config.ssl_mode, PgSslMode::VerifyFull));
}

/// The message is the ONLY thing the lift to `yadgar-lifecycle` changed, so
/// it is the only thing worth a new test.
///
/// The crate returns one `io::Error` for both handlers, so the variant that
/// used to name which one failed cannot any more. What must not be lost with
/// it is the paragraph: an operator meeting this in a crash loop has to read
/// that BOTH signals are involved, that SIGTERM is the one Kubernetes sends,
/// and that there is no configuration value to go and correct. `main` prints
/// this through `Display`, so `Display` is where it is asserted.
///
/// **The `Err` path itself is not reachable from a test.** Producing it means
/// exhausting the process's signal-handler resources, which would break every
/// other test in the binary. So this asserts what an operator READS, not that
/// the failure occurs.
#[test]
fn a_handler_that_cannot_be_installed_names_both_signals_and_the_response() {
    let rendered = BootError::SignalHandler {
        source: std::io::Error::other("too many signal handlers"),
    }
    .to_string();

    for expected in [
        "SIGTERM",
        "SIGINT",
        "too many signal handlers",
        "no value to correct",
    ] {
        assert!(
            rendered.contains(expected),
            "the refusal no longer carries {expected:?}: {rendered}"
        );
    }
}
