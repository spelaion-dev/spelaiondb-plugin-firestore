//! What the tests share: where the emulator is, and writing documents to it directly, as an
//! administrator, through this crate's own HTTP client.

#![allow(dead_code)]

use std::sync::Arc;
use std::time::Duration;

use hyper::Method;
use serde_json::{Value, json};
use spelaion_driver_api::TlsMode;
use spelaion_driver_firestore::http::{Client, Credential, Endpoint};
use spelaion_driver_firestore::tls;

/// The emulator's address, from `SPELAION_TEST_FIRESTORE`; `None` (and a notice) without it.
pub fn emulator() -> Option<(String, u16)> {
    address("SPELAION_TEST_FIRESTORE")
}

/// An address from `variable`; `None` (and a notice) without it.
pub fn address(variable: &str) -> Option<(String, u16)> {
    let Ok(addr) = std::env::var(variable) else {
        eprintln!("{variable} not set: test skipped");
        return None;
    };
    let (host, port) = addr.rsplit_once(':').expect("host:port");
    Some((host.to_string(), port.parse().expect("a port")))
}

fn client(host: &str, port: u16) -> Client {
    Client::new(Arc::new(Endpoint::new(
        host.to_string(),
        port,
        None,
        tls::configure(TlsMode::Disable, None, None).unwrap(),
        Duration::from_secs(10),
        Credential::Emulator,
    )))
}

/// Deletes every document of `project`'s default database.
pub async fn reset(host: &str, port: u16, project: &str) {
    let path = format!("/emulator/v1/projects/{project}/databases/(default)/documents");
    let response = client(host, port)
        .send(Method::DELETE, &path, None)
        .await
        .expect("the emulator answers");
    assert!(response.status.is_success(), "{}", response.status);
}

/// Applies `writes` to `database` (`projects/<p>/databases/<d>`) in one commit.
pub async fn commit(host: &str, port: u16, database: &str, writes: Vec<Value>) {
    let path = format!("/v1/{database}/documents:commit");
    let response = client(host, port)
        .send(
            Method::POST,
            &path,
            Some(json!({"writes": writes}).to_string()),
        )
        .await
        .expect("the emulator answers");
    assert!(
        response.status.is_success(),
        "{}: {}",
        response.status,
        String::from_utf8_lossy(&response.body)
    );
}

/// The fields of the document `name` (its whole name, plain ids or not), `None` when it is not
/// there.
pub async fn document(host: &str, port: u16, name: &str) -> Option<Value> {
    let root = format!("{}/documents", name.split("/documents/").next().unwrap());
    let path = spelaion_driver_firestore::url_path(name, &root).expect("a document's name");
    let response = client(host, port)
        .send(Method::GET, &path, None)
        .await
        .expect("the emulator answers");
    if response.status.as_u16() == 404 {
        return None;
    }
    assert!(response.status.is_success(), "{}", response.status);
    let mut document: Value = serde_json::from_slice(&response.body).expect("a document");
    Some(document["fields"].take())
}

/// A token shaped like a JWT, as the core signs them: the emulator reads its claims and checks
/// no signature.
pub fn token(subject: &str) -> String {
    let encode = |text: &str| base64url(text.as_bytes());
    format!(
        "{}.{}.{}",
        encode(r#"{"alg":"RS256","typ":"JWT","kid":"test"}"#),
        encode(&format!(
            r#"{{"iss":"{subject}","sub":"{subject}","aud":"https://firestore.googleapis.com/","iat":1764590000,"exp":4102444800}}"#
        )),
        encode("not a signature")
    )
}

fn base64url(bytes: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut out = String::new();
    for chunk in bytes.chunks(3) {
        let n = match chunk.len() {
            3 => (u32::from(chunk[0]) << 16) | (u32::from(chunk[1]) << 8) | u32::from(chunk[2]),
            2 => (u32::from(chunk[0]) << 16) | (u32::from(chunk[1]) << 8),
            _ => u32::from(chunk[0]) << 16,
        };
        let chars = chunk.len() + 1;
        for i in 0..chars {
            out.push(TABLE[((n >> (18 - 6 * i)) & 63) as usize] as char);
        }
    }
    out
}
