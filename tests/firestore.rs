//! Tests against Google's Firestore emulator (Google Cloud CLI 594.0.1's, its REST API).
//!
//! They need `SPELAION_TEST_FIRESTORE=host:port` and, for Google's mode, `SPELAION_TEST_FIRESTORE_TLS`
//! (HTTPS in front of the same emulator, with a certificate for `firestore.spelaion.test` signed
//! by `testing/keys/ca.crt`). Locally: `ci/services.sh` and
//! `SPELAION_TEST_FIRESTORE=127.0.0.1:19085 SPELAION_TEST_FIRESTORE_TLS=127.0.0.1:19485 cargo test`.
//! Without the variables they are skipped with a notice, which does not count as tested. Each
//! test uses a project of its own, which the emulator keeps apart.

use std::path::PathBuf;

use arrow::array::{
    Array, BooleanArray, Float64Array, Int64Array, StringArray, TimestampMicrosecondArray,
};
use futures_util::{StreamExt, TryStreamExt};
use serde_json::{Value, json};
use spelaion_driver_api::{
    ConnectParams, Connection, Driver, DriverError, ExecEvent, ExecOptions, LogicalType,
    ObjectKind, Secret, TlsMode,
};
use spelaion_driver_firestore::FirestoreDriver;

mod common;

fn database(project: &str) -> String {
    format!("projects/{project}/databases/(default)")
}

fn emulator_params(host: &str, port: u16, project: &str) -> ConnectParams {
    ConnectParams {
        host: host.into(),
        port,
        database: database(project),
        tls: TlsMode::Disable,
        ..Default::default()
    }
}

async fn fresh(project: &str) -> Option<(String, u16, Box<dyn Connection>)> {
    let (host, port) = common::emulator()?;
    common::reset(&host, port, project).await;
    let connection = FirestoreDriver
        .connect(&emulator_params(&host, port, project))
        .await
        .expect("connecting to the emulator");
    Some((host, port, connection))
}

fn update(project: &str, path: &str, fields: Value) -> Value {
    json!({"update": {"name": format!("{}/documents/{path}", database(project)), "fields": fields}})
}

/// What a request returned: its columns' names and logical types, and its batches.
struct Answer {
    columns: Vec<(String, LogicalType)>,
    batches: Vec<arrow::array::RecordBatch>,
}

impl Answer {
    fn rows(&self) -> usize {
        self.batches.iter().map(|b| b.num_rows()).sum()
    }

    fn column<T: 'static + Clone>(&self, name: &str) -> T {
        let index = self
            .columns
            .iter()
            .position(|(n, _)| n == name)
            .unwrap_or_else(|| panic!("no column {name}"));
        self.batches[0]
            .column(index)
            .as_any()
            .downcast_ref::<T>()
            .unwrap_or_else(|| panic!("column {name} is not of the type asked"))
            .clone()
    }
}

async fn run(connection: &dyn Connection, request: Value, batch_size: usize) -> Answer {
    let events: Vec<ExecEvent> = connection
        .execute_request(
            request,
            &ExecOptions {
                batch_size,
                ..Default::default()
            },
        )
        .await
        .expect("the request starts")
        .try_collect()
        .await
        .expect("the request runs");
    let mut columns = Vec::new();
    let mut batches = Vec::new();
    for event in events {
        match event {
            ExecEvent::Columns(schema) => {
                columns = schema
                    .columns
                    .iter()
                    .map(|c| (c.name.clone(), c.logical))
                    .collect();
            }
            ExecEvent::Batch(batch) => batches.push(batch),
            _ => {}
        }
    }
    Answer { columns, batches }
}

fn query(project: &str, structured: Value) -> Value {
    json!({"runQuery": {"parent": format!("{}/documents", database(project)), "structuredQuery": structured}})
}

#[tokio::test]
async fn the_explorer_lists_root_collections() {
    let project = "explorer";
    let Some((host, port, connection)) = fresh(project).await else {
        return;
    };
    common::commit(
        &host,
        port,
        &database(project),
        vec![
            update(project, "users/alice", json!({})),
            update(project, "orders/o1", json!({})),
            update(project, "users/alice/notes/n1", json!({})),
        ],
    )
    .await;
    let schemas = connection.list_schemas().await.unwrap();
    assert_eq!(schemas.len(), 1);
    assert_eq!(schemas[0].name, "(default)");
    let objects = connection.list_objects("(default)").await.unwrap();
    let names: Vec<_> = objects.iter().map(|o| o.name.as_str()).collect();
    assert_eq!(names, ["orders", "users"]);
    assert!(objects.iter().all(|o| o.kind == ObjectKind::Collection));
    let table = connection
        .describe_table("(default)", "users")
        .await
        .unwrap();
    assert!(table.columns.is_empty());
    assert_eq!(
        connection.current_database().await.unwrap().as_deref(),
        Some(database(project).as_str())
    );
    assert_eq!(
        connection.server_version().await.unwrap(),
        "Firestore emulator"
    );
}

#[tokio::test]
async fn a_query_filters_orders_limits_and_types_its_columns() {
    let project = "types";
    let Some((host, port, connection)) = fresh(project).await else {
        return;
    };
    common::commit(
        &host,
        port,
        &database(project),
        vec![
            update(
                project,
                "users/alice",
                json!({
                    "age": {"integerValue": "30"},
                    "score": {"doubleValue": 9.5},
                    "active": {"booleanValue": true},
                    "name": {"stringValue": "Alice"},
                    "since": {"timestampValue": "2024-05-01T12:00:00.123456Z"},
                    "tags": {"arrayValue": {"values": [{"stringValue": "a"}, {"integerValue": "2"}]}},
                    "home": {"geoPointValue": {"latitude": 40.4, "longitude": -3.7}},
                    "boss": {"referenceValue": format!("{}/documents/users/bob", database(project))},
                    "photo": {"bytesValue": "AQID"},
                    "address": {"mapValue": {"fields": {"city": {"stringValue": "Madrid"}}}},
                    "nothing": {"nullValue": null},
                }),
            ),
            update(project, "users/bob", json!({"age": {"integerValue": "15"}, "name": {"stringValue": "Bob"}})),
            update(project, "users/carol", json!({"age": {"integerValue": "40"}, "name": {"stringValue": "Carol"}})),
        ],
    )
    .await;
    let answer = run(
        connection.as_ref(),
        query(
            project,
            json!({
                "from": [{"collectionId": "users", "allDescendants": false}],
                "where": {"fieldFilter": {"field": {"fieldPath": "age"}, "op": "GREATER_THAN_OR_EQUAL",
                                          "value": {"integerValue": "18"}}},
                "orderBy": [{"field": {"fieldPath": "age"}, "direction": "ASCENDING"}],
                "limit": 10,
            }),
        ),
        100,
    )
    .await;
    assert_eq!(answer.rows(), 2);
    let types: Vec<(&str, LogicalType)> = answer
        .columns
        .iter()
        .map(|(n, t)| (n.as_str(), *t))
        .collect();
    assert_eq!(
        types,
        [
            ("_id", LogicalType::Text),
            ("age", LogicalType::Int),
            ("score", LogicalType::Float),
            ("active", LogicalType::Bool),
            ("name", LogicalType::Text),
            ("since", LogicalType::TimestampTz),
            ("tags", LogicalType::Json),
            ("home", LogicalType::Json),
            ("boss", LogicalType::Json),
            ("photo", LogicalType::Json),
            ("address", LogicalType::Json),
            ("nothing", LogicalType::Json),
            ("…", LogicalType::Json),
        ]
    );
    let ids: StringArray = answer.column("_id");
    assert_eq!((ids.value(0), ids.value(1)), ("alice", "carol"));
    let ages: Int64Array = answer.column("age");
    assert_eq!((ages.value(0), ages.value(1)), (30, 40));
    let score: Float64Array = answer.column("score");
    assert_eq!(score.value(0), 9.5);
    assert!(score.is_null(1));
    let active: BooleanArray = answer.column("active");
    assert!(active.value(0));
    let since: TimestampMicrosecondArray = answer.column("since");
    assert_eq!(since.value(0), 1_714_564_800_123_456);
    let text = |name: &str| -> Value {
        let column: StringArray = answer.column(name);
        serde_json::from_str(column.value(0)).unwrap()
    };
    assert_eq!(text("tags"), json!(["a", 2]));
    assert_eq!(text("home"), json!({"latitude": 40.4, "longitude": -3.7}));
    assert_eq!(
        text("boss"),
        json!(format!("{}/documents/users/bob", database(project)))
    );
    assert_eq!(text("photo"), json!("AQID"));
    assert_eq!(text("address"), json!({"city": "Madrid"}));
}

#[tokio::test]
async fn a_document_is_got_and_a_missing_one_is_no_row() {
    let project = "get";
    let Some((host, port, connection)) = fresh(project).await else {
        return;
    };
    common::commit(
        &host,
        port,
        &database(project),
        vec![update(
            project,
            "users/a b?#%",
            json!({"n": {"integerValue": "1"}}),
        )],
    )
    .await;
    let name =
        |path: &str| json!({"get": {"name": format!("{}/documents/{path}", database(project))}});
    // An id with characters a URL would read otherwise reaches the right document.
    let answer = run(connection.as_ref(), name("users/a b?#%"), 100).await;
    assert_eq!(answer.rows(), 1);
    let ids: StringArray = answer.column("_id");
    assert_eq!(ids.value(0), "a b?#%");
    let answer = run(connection.as_ref(), name("users/nobody"), 100).await;
    assert_eq!(answer.rows(), 0);
    assert_eq!(answer.columns.first().map(|c| c.0.as_str()), Some("_id"));
}

#[tokio::test]
async fn a_collection_group_names_each_document_by_its_path() {
    let project = "group";
    let Some((host, port, connection)) = fresh(project).await else {
        return;
    };
    common::commit(
        &host,
        port,
        &database(project),
        vec![
            update(
                project,
                "users/alice/orders/o1",
                json!({"total": {"integerValue": "5"}}),
            ),
            update(
                project,
                "users/bob/orders/o1",
                json!({"total": {"integerValue": "7"}}),
            ),
        ],
    )
    .await;
    let answer = run(
        connection.as_ref(),
        query(
            project,
            json!({"from": [{"collectionId": "orders", "allDescendants": true}],
                   "orderBy": [{"field": {"fieldPath": "total"}, "direction": "ASCENDING"}]}),
        ),
        100,
    )
    .await;
    let ids: StringArray = answer.column("_id");
    assert_eq!(
        (ids.value(0), ids.value(1)),
        ("users/alice/orders/o1", "users/bob/orders/o1")
    );
}

#[tokio::test]
async fn a_large_answer_arrives_in_batches() {
    let project = "batches";
    let Some((host, port, connection)) = fresh(project).await else {
        return;
    };
    for chunk in 0..3 {
        let writes = (0..400)
            .map(|i| {
                let n = chunk * 400 + i;
                update(
                    project,
                    &format!("items/i{n:05}"),
                    json!({"n": {"integerValue": n.to_string()}}),
                )
            })
            .collect();
        common::commit(&host, port, &database(project), writes).await;
    }
    let answer = run(
        connection.as_ref(),
        query(project, json!({"from": [{"collectionId": "items"}]})),
        100,
    )
    .await;
    assert_eq!(answer.rows(), 1200);
    assert_eq!(answer.batches.len(), 12);
    assert!(answer.batches.iter().all(|b| b.num_rows() == 100));
}

#[tokio::test]
async fn what_is_outside_the_database_is_never_sent() {
    let project = "outside";
    let Some((_, _, connection)) = fresh(project).await else {
        return;
    };
    for request in [
        json!({"get": {"name": "projects/other/databases/(default)/documents/users/alice"}}),
        json!({"runQuery": {"parent": "projects/other/databases/(default)/documents",
                            "structuredQuery": {"from": [{"collectionId": "users"}]}}}),
        json!({"commit": {"writes": []}}),
    ] {
        let Err(error) = connection
            .execute_request(request.clone(), &ExecOptions::default())
            .await
        else {
            panic!("{request} was sent");
        };
        assert!(error.to_string().contains("does not run"), "{error}");
    }
}

#[tokio::test]
async fn the_server_refusing_a_query_is_its_error() {
    let project = "refused";
    let Some((_, _, connection)) = fresh(project).await else {
        return;
    };
    let events: Vec<_> = connection
        .execute_request(
            query(
                project,
                json!({"from": [{"collectionId": "a"}],
                       "where": {"fieldFilter": {"field": {"fieldPath": "x"}, "op": "NOPE",
                                                 "value": {"integerValue": "1"}}}}),
            ),
            &ExecOptions::default(),
        )
        .await
        .unwrap()
        .collect::<Vec<_>>()
        .await;
    assert!(
        matches!(events.last(), Some(Err(DriverError::Database { .. }))),
        "{events:?}"
    );
}

#[tokio::test]
async fn credentials_go_only_where_the_core_says() {
    let Some((host, port)) = common::emulator() else {
        return;
    };
    // The emulator over plain HTTP takes none.
    let mut params = emulator_params(&host, port, "credentials");
    params.password = Some(Secret::new("a-token"));
    let Err(error) = FirestoreDriver.connect(&params).await else {
        panic!("it connected");
    };
    assert!(error.to_string().contains("takes no credential"), "{error}");
    assert!(!error.to_string().contains("a-token"));
    // Google's host is never reached without one, nor with a TLS that is not verified.
    params.password = None;
    params.tls = TlsMode::VerifyFull;
    let Err(error) = FirestoreDriver.connect(&params).await else {
        panic!("it connected");
    };
    assert!(error.to_string().contains("needs a credential"), "{error}");
    params.tls = TlsMode::Require;
    params.password = Some(Secret::new("a-token"));
    assert!(FirestoreDriver.connect(&params).await.is_err());
    // Nor is there read-only mode to pretend.
    let mut params = emulator_params(&host, port, "credentials");
    params.read_only = true;
    assert!(FirestoreDriver.connect(&params).await.is_err());
}

/// Google's mode, against the emulator behind TLS: the token travels over verified TLS, a
/// renewed one replaces it for the next requests, and none is ever shown.
#[tokio::test]
async fn googles_mode_sends_the_token_over_verified_tls_and_takes_a_renewed_one() {
    let (Some((emulator_host, emulator_port)), Some((host, port))) = (
        common::emulator(),
        common::address("SPELAION_TEST_FIRESTORE_TLS"),
    ) else {
        return;
    };
    let project = "google";
    common::reset(&emulator_host, emulator_port, project).await;
    common::commit(
        &emulator_host,
        emulator_port,
        &database(project),
        vec![update(
            project,
            "users/alice",
            json!({"n": {"integerValue": "1"}}),
        )],
    )
    .await;
    let ca = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("testing/keys/ca.crt");
    let first = common::token("first@spelaion.test");
    let params = ConnectParams {
        // The certificate's name, reached at the TLS front's address, as through a tunnel.
        host: "firestore.spelaion.test".into(),
        port: 443,
        connect_addr: Some(format!("{host}:{port}").parse().unwrap()),
        database: database(project),
        tls: TlsMode::VerifyFull,
        ca_certificate: Some(ca.clone()),
        password: Some(Secret::new(first.clone())),
        ..Default::default()
    };
    let connection = FirestoreDriver
        .connect(&params)
        .await
        .expect("connecting over TLS");
    let get = json!({"get": {"name": format!("{}/documents/users/alice", database(project))}});
    assert_eq!(run(connection.as_ref(), get.clone(), 100).await.rows(), 1);
    assert_eq!(
        connection.server_version().await.unwrap(),
        "Cloud Firestore"
    );

    // A renewed token is what the next request carries: one the emulator refuses shows it.
    let garbage = "renewed-but-not-a-jwt-7c1d";
    connection
        .renew_password(Secret::new(garbage))
        .await
        .expect("renewing");
    let Err(error) = connection
        .execute_request(get.clone(), &ExecOptions::default())
        .await
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
    else {
        panic!("the emulator took a token that is not a JWT");
    };
    assert!(!error.to_string().contains(garbage), "{error}");
    connection
        .renew_password(Secret::new(common::token("second@spelaion.test")))
        .await
        .unwrap();
    assert_eq!(run(connection.as_ref(), get, 100).await.rows(), 1);

    // A certificate for another name is refused, whatever the token.
    let mut wrong = params.clone();
    wrong.host = "elsewhere.spelaion.test".into();
    assert!(FirestoreDriver.connect(&wrong).await.is_err());
}
