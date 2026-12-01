//! The conformance set of SpelaionDB's plugin protocol, run against this plugin's own program
//! (ADR-042), through requests (protocol 1.1, ADR-056): it starts, speaks the protocol's version,
//! opens sessions, returns results in the order the contract says, fails without hanging and
//! ends when its input closes. The emulator has no request that runs for long, so there is no
//! cancel to check here. What documents look like is `tests/firestore.rs`.
//!
//! It needs the emulator (`ci/services.sh`, `SPELAION_TEST_FIRESTORE=127.0.0.1:19085`). Without
//! the variable it is skipped, which does not count as tested.

use serde_json::json;
use spelaion_driver_api::{ConnectParams, TlsMode};
use spelaion_plugin_host::conformance::{RequestTarget, assert_conforms_requests};

mod common;

const PROGRAM: &str = env!("CARGO_BIN_EXE_spelaiondb-plugin-firestore");

#[tokio::test]
async fn the_plugin_conforms() {
    let Some((host, port)) = common::emulator() else {
        return;
    };
    let database = "projects/conformance/databases/(default)";
    common::reset(&host, port, "conformance").await;
    common::commit(
        &host,
        port,
        database,
        vec![json!({"update": {
            "name": format!("{database}/documents/one/row"),
            "fields": {"n": {"integerValue": "1"}},
        }})],
    )
    .await;
    let target = RequestTarget {
        program: PROGRAM.into(),
        engine: "firestore".into(),
        params: ConnectParams {
            host,
            port,
            database: database.into(),
            tls: TlsMode::Disable,
            ..Default::default()
        },
        one_row: json!({"get": {"name": format!("{database}/documents/one/row")}}),
        refused: json!({"runQuery": {"parent": format!("{database}/documents"), "structuredQuery": {
            "from": [{"collectionId": "one"}],
            "where": {"fieldFilter": {"field": {"fieldPath": "n"}, "op": "NOT_AN_OPERATOR",
                                      "value": {"integerValue": "1"}}},
        }}}),
        slow: None,
    };
    assert_conforms_requests(&target).await;
}

/// `plugin.toml` is what SpelaionDB's pin says of this plugin: it must be what the program
/// says of itself. The program says it without a server.
#[tokio::test]
async fn the_manifest_is_what_the_program_says() {
    let manifest = include_str!("../plugin.toml");
    let value = |key: &str| -> String {
        manifest
            .lines()
            .find_map(|line| line.strip_prefix(&format!("{key} = ")))
            .unwrap_or_else(|| panic!("plugin.toml has no `{key}`"))
            .trim()
            .to_string()
    };
    let plugin = spelaion_plugin_host::Plugin::new(PROGRAM);
    let info = plugin.describe().await.expect("the program starts");

    assert_eq!(value("protocol"), format!("\"{}\"", info.protocol));
    let engines: Vec<String> = info.engines.iter().map(|e| format!("\"{e}\"")).collect();
    assert_eq!(value("engines"), format!("[{}]", engines.join(", ")));
    assert_eq!(info.plugin.name, env!("CARGO_PKG_NAME"));
    assert_eq!(info.plugin.version, env!("CARGO_PKG_VERSION"));
    let min_app = value("min_app");
    let numbers = min_app.trim_matches('"').split('.').count();
    assert_eq!(numbers, 3, "min_app = {min_app}");
}
