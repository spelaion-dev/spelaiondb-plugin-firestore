//! Google Cloud Firestore for SpelaionDB, served as a plugin (SpelaionDB's ADR-041 and ADR-042).
//!
//! Firestore's REST API (v1). SpelaionDB's core reads what the user types (the query builder of
//! Firestore's libraries, ADR-056) and sends this plugin the exact request it checked:
//!
//! - `{"runQuery": {"parent": "projects/p/databases/d/documents[/…]", "structuredQuery": {…}}}`,
//!   posted to `{parent}:runQuery`, whose answer is streamed and read only as fast as SpelaionDB
//!   asks for rows;
//! - `{"get": {"name": "projects/p/databases/d/documents/…"}}`, one document, or none;
//! - `{"commit": {"writes": [{"update": {…}}, {"delete": "…"}]}}`, posted to `:commit`, which
//!   applies all of its writes or none; an update may carry `updateTransforms`, what the server
//!   itself works out (its time, an increment, elements of a list);
//! - `{"create": {"parent": "…/documents[/…]", "collectionId": "…", "document": {…}}}`, a new
//!   document whose id the server gives: it is answered as a row, so the id is seen.
//!
//! A write is sent once and never again. When its answer is lost, the error says that it may
//! have been applied.
//!
//! A request's names must be under the connection's own database: anything else is refused
//! before it is sent. The plugin never reads the text the user typed.
//!
//! **Credentials are the core's (ADR-095).** On Google's host (`verify-full`) the password is an
//! access token the core gave, and the core sends a new one (`renew_password`) before it expires;
//! the plugin reads no key file, no environment variable and no metadata server. The emulator
//! (`disable`) gets no credential at all: it is sent `Bearer owner`, which it reads as an
//! administrator.
//!
//! Read-only mode and agents are not offered (ADR-056, point 6).

pub mod documents;
pub mod http;
pub mod tls;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use futures_util::stream;
use http_body_util::BodyExt;
use hyper::{Method, StatusCode};
use serde_json::{Value as Json, json};
use spelaion_driver_api::{
    CancelHandle, Capabilities, ConnectParams, Connection, Driver, DriverError, EventStream,
    ExecEvent, ExecOptions, KeepAlive, Notice, ObjectInfo, ObjectKind, Result, SchemaColumn,
    SchemaInfo, Secret, TableInfo, TlsMode,
};
use tokio::sync::{Notify, mpsc};

use crate::documents::{Document, Layout};
use crate::http::{ArrayReader, Client, Credential, Endpoint};

/// The most collection names the explorer lists for one database.
const MAX_COLLECTIONS: usize = 10_000;

/// What `connect` reads to see that the server answers: a document nobody writes.
const CHECK_DOCUMENT: &str = "spelaion-connection-check/spelaion";

/// The engine.
#[derive(Debug, Clone, Copy, Default)]
pub struct FirestoreDriver;

/// `projects/<p>/databases/<d>` when `text` is exactly that, each part plain (letters, digits and
/// `-_.:()`, as project ids, `(default)` and named databases are); `None` otherwise. Nothing else
/// ever reaches a request's path.
pub fn database_name(text: &str) -> Option<String> {
    let plain = |part: &str| {
        !part.is_empty()
            && part
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"-_.:()".contains(&b))
    };
    match text.split('/').collect::<Vec<_>>().as_slice() {
        ["projects", project, "databases", name] if plain(project) && plain(name) => {
            Some(text.to_string())
        }
        _ => None,
    }
}

/// A path below `root` (`projects/…/documents`) as the REST API's URL wants it: each segment
/// percent-encoded, so an id holding `?`, `#`, `%` or a space cannot change the request. `None`
/// when `name` is not `root` or under it, or has an empty, `.` or `..` segment.
pub fn url_path(name: &str, root: &str) -> Option<String> {
    let below = if name == root {
        ""
    } else {
        name.strip_prefix(root)?.strip_prefix('/')?
    };
    let mut path = format!("/v1/{root}");
    if below.is_empty() {
        return Some(path);
    }
    for segment in below.split('/') {
        if segment.is_empty() || segment == "." || segment == ".." {
            return None;
        }
        path.push('/');
        for byte in segment.bytes() {
            if byte.is_ascii_alphanumeric() || b"-_.~()".contains(&byte) {
                path.push(byte as char);
            } else {
                path.push_str(&format!("%{byte:02X}"));
            }
        }
    }
    Some(path)
}

#[async_trait]
impl Driver for FirestoreDriver {
    fn engine(&self) -> &str {
        "firestore"
    }

    async fn connect(&self, params: &ConnectParams) -> Result<Box<dyn Connection>> {
        if params.read_only {
            // SpelaionDB's core does not open such a connection (ADR-056, point 6); if it ever
            // did, nothing here could keep it read-only.
            return Err(DriverError::Connection(
                "Firestore has no read-only mode in SpelaionDB".into(),
            ));
        }
        let database = database_name(&params.database).ok_or_else(|| {
            DriverError::Connection(
                "the database is projects/<project>/databases/<database> (the default one is \
                 projects/<project>/databases/(default))"
                    .into(),
            )
        })?;
        let password = params
            .password
            .as_ref()
            .filter(|p| !p.expose().is_empty())
            .cloned();
        // The core says which: Google's host, verified, with a token; or the emulator, plain,
        // with none (ADR-095, points 5 and 6).
        let credential = match (params.tls, password) {
            (TlsMode::VerifyFull, Some(token)) => Credential::Token(token),
            (TlsMode::VerifyFull, None) => {
                return Err(DriverError::Connection(
                    "Google's Firestore needs a credential, and SpelaionDB gave none".into(),
                ));
            }
            (TlsMode::Disable, None) => Credential::Emulator,
            (TlsMode::Disable, Some(_)) => {
                return Err(DriverError::Connection(
                    "the Firestore emulator takes no credential: none is sent over plain HTTP"
                        .into(),
                ));
            }
            (TlsMode::Prefer | TlsMode::Require | TlsMode::VerifyCa, _) => {
                return Err(DriverError::Connection(
                    "Firestore is reached with verified TLS (Google's host) or none (the \
                     emulator)"
                        .into(),
                ));
            }
        };
        let emulator = matches!(credential, Credential::Emulator);
        let tls = tls::configure(params.tls, params.ca_certificate.as_deref(), None)?;
        let endpoint = Arc::new(Endpoint::new(
            params.host.clone(),
            params.port,
            params.connect_addr,
            tls,
            params.connect_timeout(),
            credential,
        ));
        let connection = FirestoreConnection {
            capabilities: Capabilities {
                cancel: true,
                schemas: true,
                ..Capabilities::default()
            },
            client: Arc::new(tokio::sync::Mutex::new(Client::new(endpoint.clone()))),
            endpoint,
            root: format!("{database}/documents"),
            database,
            emulator,
            running: Arc::new(Mutex::new(None)),
        };
        // One cheap request proves the address, the credential and the database: a document
        // that is not there, which costs one read and needs only the right to read documents.
        tokio::time::timeout(params.connect_timeout(), connection.check())
            .await
            .map_err(|_| {
                DriverError::Connection(format!(
                    "the server did not answer within {} s",
                    params.connect_timeout().as_secs()
                ))
            })?
            .map_err(|error| match error {
                DriverError::Database { message, .. } => DriverError::Connection(message),
                other => other,
            })?;
        Ok(Box::new(connection))
    }
}

/// One answer's JSON; the server's error as a driver error.
fn answer(endpoint: &Endpoint, status: StatusCode, body: &[u8]) -> Result<Json> {
    let json: Option<Json> = serde_json::from_slice(body).ok();
    if status.is_success() {
        return json.ok_or_else(|| DriverError::Other("the server's answer is not JSON".into()));
    }
    Err(error_of(endpoint, status, json.as_ref(), body))
}

/// What a failed answer says: Google's `{"error": {"code", "message", "status"}}`.
fn error_of(
    endpoint: &Endpoint,
    status: StatusCode,
    json: Option<&Json>,
    body: &[u8],
) -> DriverError {
    let error = json.map(|j| j.get("error").unwrap_or(j));
    let message = error
        .and_then(|e| e.get("message"))
        .and_then(Json::as_str)
        .map(|m| endpoint.scrub(m.trim()))
        .unwrap_or_else(|| endpoint.scrub(String::from_utf8_lossy(body).trim()));
    let code = error
        .and_then(|e| e.get("status"))
        .and_then(Json::as_str)
        .map(str::to_string);
    match status {
        StatusCode::UNAUTHORIZED => DriverError::Connection(format!(
            "Google refused the credential ({status}): it may have expired; reconnecting gives a \
             new one. {message}"
        )),
        StatusCode::FORBIDDEN => DriverError::Database {
            code,
            message: format!("the credential may not do this ({status}): {message}"),
            detail: None,
            hint: None,
            position: None,
        },
        _ if status.is_client_error() || error.is_some() => DriverError::Database {
            code,
            message,
            detail: None,
            hint: None,
            position: None,
        },
        _ => DriverError::Connection(format!("the server answered {status}: {message}")),
    }
}

/// A request the core sent, checked against this connection's database.
enum Request {
    /// `runQuery`: the URL path and the body.
    Query {
        path: String,
        body: String,
        group: bool,
    },
    /// `get`: the URL path.
    Get { path: String },
    /// `commit` or `create`.
    Write(Write),
}

/// A request that changes data.
struct Write {
    path: String,
    body: String,
    /// How many documents it changes, when that is known before the answer: Firestore does not
    /// say whether a document it deletes was there.
    changes: Option<u64>,
    /// Whether the answer is the document it made (`create`).
    created: bool,
}

impl Request {
    fn read(request: &Json, root: &str) -> Result<Request> {
        let refused = |why: &str| {
            DriverError::Other(format!(
                "SpelaionDB sent a request this plugin does not run: {why}"
            ))
        };
        let object = request
            .as_object()
            .filter(|o| o.len() == 1)
            .ok_or_else(|| refused("not one request"))?;
        if let Some(query) = object.get("runQuery") {
            let parent = query
                .get("parent")
                .and_then(Json::as_str)
                .ok_or_else(|| refused("a query without its parent"))?;
            let structured = query
                .get("structuredQuery")
                .filter(|q| q.is_object())
                .ok_or_else(|| refused("a query without its structuredQuery"))?;
            let path = url_path(parent, root)
                .ok_or_else(|| refused("a parent outside this connection's database"))?;
            let group = structured
                .get("from")
                .and_then(Json::as_array)
                .is_some_and(|from| {
                    from.iter()
                        .any(|f| f.get("allDescendants") == Some(&Json::Bool(true)))
                });
            return Ok(Request::Query {
                path: format!("{path}:runQuery"),
                body: json!({"structuredQuery": structured}).to_string(),
                group,
            });
        }
        if let Some(get) = object.get("get") {
            let name = get
                .get("name")
                .and_then(Json::as_str)
                .ok_or_else(|| refused("a get without its name"))?;
            let path = url_path(name, root)
                .filter(|_| name != root)
                .ok_or_else(|| refused("a document outside this connection's database"))?;
            return Ok(Request::Get { path });
        }
        if let Some(commit) = object.get("commit") {
            return Self::commit(commit, root)
                .map(Request::Write)
                .map_err(refused);
        }
        if let Some(create) = object.get("create") {
            return Self::create(create, root)
                .map(Request::Write)
                .map_err(refused);
        }
        Err(refused("not runQuery, get, commit or create"))
    }

    /// Writes of documents under this connection's database, and nothing else beside them.
    fn commit(commit: &Json, root: &str) -> std::result::Result<Write, &'static str> {
        let writes = commit
            .as_object()
            .filter(|c| c.len() == 1)
            .and_then(|c| c.get("writes"))
            .and_then(Json::as_array)
            .filter(|w| !w.is_empty())
            .ok_or("a commit that is not a list of writes")?;
        let mut deletes = false;
        for write in writes {
            let write = write.as_object().ok_or("a write that is not one")?;
            if !write.keys().all(|key| {
                matches!(
                    key.as_str(),
                    "update" | "delete" | "updateMask" | "currentDocument" | "updateTransforms"
                )
            }) {
                return Err("a write with something this plugin does not know");
            }
            if let Some(transforms) = write.get("updateTransforms")
                && (!write.contains_key("update")
                    || !transforms.as_array().is_some_and(|t| !t.is_empty()))
            {
                return Err("transforms that are not a list, or not of an update");
            }
            let name = match (write.get("update"), write.get("delete")) {
                (Some(update), None) => update.get("name").and_then(Json::as_str),
                (None, Some(delete)) => {
                    deletes = true;
                    delete.as_str()
                }
                _ => return Err("a write that is not one update or one delete"),
            }
            .ok_or("a write without its document's name")?;
            url_path(name, root)
                .filter(|_| name != root)
                .ok_or("a write outside this connection's database")?;
        }
        let path = url_path(root, root).expect("the root");
        Ok(Write {
            path: format!("{path}:commit"),
            body: json!({"writes": writes}).to_string(),
            changes: (!deletes).then_some(writes.len() as u64),
            created: false,
        })
    }

    /// A new document of a collection under this connection's database.
    fn create(create: &Json, root: &str) -> std::result::Result<Write, &'static str> {
        let text = |key: &str| create.get(key).and_then(Json::as_str);
        let parent = text("parent").ok_or("a create without its parent")?;
        let collection = text("collectionId")
            .filter(|id| !id.contains('/'))
            .ok_or("a create without its collection")?;
        let fields = create
            .pointer("/document/fields")
            .filter(|f| f.is_object())
            .ok_or("a create without its fields")?;
        let path = url_path(&format!("{parent}/{collection}"), root)
            .ok_or("a collection outside this connection's database")?;
        Ok(Write {
            path,
            body: json!({"fields": fields}).to_string(),
            changes: Some(1),
            created: true,
        })
    }
}

pub struct FirestoreConnection {
    capabilities: Capabilities,
    endpoint: Arc<Endpoint>,
    /// For the catalog's requests, one at a time on a kept connection.
    client: Arc<tokio::sync::Mutex<Client>>,
    /// `projects/<p>/databases/<d>`.
    database: String,
    /// `projects/<p>/databases/<d>/documents`.
    root: String,
    emulator: bool,
    /// What stops the request running now.
    running: Arc<Mutex<Option<Arc<Notify>>>>,
}

impl FirestoreConnection {
    /// The names of the database's root collections, at most `limit`.
    async fn collection_ids(&self, limit: usize) -> Result<Vec<String>> {
        let path = format!(
            "{}:listCollectionIds",
            url_path(&self.root, &self.root).expect("the root")
        );
        let mut names = Vec::new();
        let mut token: Option<String> = None;
        loop {
            let mut body = json!({"pageSize": limit.min(300)});
            if let Some(token) = &token {
                body["pageToken"] = json!(token);
            }
            let response = self
                .client
                .lock()
                .await
                .send(Method::POST, &path, Some(body.to_string()))
                .await?;
            let page = answer(&self.endpoint, response.status, &response.body)?;
            if let Some(ids) = page.get("collectionIds").and_then(Json::as_array) {
                names.extend(ids.iter().filter_map(Json::as_str).map(str::to_string));
            }
            token = page
                .get("nextPageToken")
                .and_then(Json::as_str)
                .filter(|t| !t.is_empty())
                .map(str::to_string);
            if token.is_none() || names.len() >= limit {
                break;
            }
        }
        names.truncate(limit);
        Ok(names)
    }

    /// Reads one document that is not expected to be there: found or not, the server answered
    /// with the credential and the database given.
    async fn check(&self) -> Result<()> {
        let name = format!("{}/{CHECK_DOCUMENT}", self.root);
        let path = url_path(&name, &self.root).expect("a path under the root");
        let response = self
            .client
            .lock()
            .await
            .send(Method::GET, &path, None)
            .await?;
        if response.status == StatusCode::NOT_FOUND {
            return Ok(());
        }
        answer(&self.endpoint, response.status, &response.body).map(|_| ())
    }

    /// The schema the explorer shows the database as: its id (`(default)`).
    fn schema_name(&self) -> &str {
        self.database.rsplit('/').next().unwrap_or(&self.database)
    }
}

/// Why sending events stopped.
enum Stopped {
    /// The core dropped the stream.
    Gone,
    Failed(DriverError),
}

impl From<DriverError> for Stopped {
    fn from(error: DriverError) -> Self {
        Stopped::Failed(error)
    }
}

async fn send(
    sender: &mpsc::Sender<Result<ExecEvent>>,
    event: Result<ExecEvent>,
) -> std::result::Result<(), Stopped> {
    sender.send(event).await.map_err(|_| Stopped::Gone)
}

/// Sends `documents` as the next batch, the columns first when this is the first.
async fn flush(
    layout: &mut Option<Layout>,
    documents: &mut Vec<Document>,
    sender: &mpsc::Sender<Result<ExecEvent>>,
) -> std::result::Result<(), Stopped> {
    let layout = match layout {
        Some(layout) => layout,
        None => {
            let first = Layout::from_first(documents);
            send(sender, Ok(ExecEvent::Columns(first.schema()))).await?;
            layout.insert(first)
        }
    };
    if !documents.is_empty() {
        send(sender, Ok(ExecEvent::Batch(layout.batch(documents)?))).await?;
        documents.clear();
    }
    Ok(())
}

/// A query's documents as they arrive, `batch_size` at a time: the first batch decides the
/// columns. The body is read only when the core has taken the last batch.
async fn stream_query(
    endpoint: Arc<Endpoint>,
    path: String,
    body: String,
    root: String,
    group: bool,
    batch_size: usize,
    sender: &mpsc::Sender<Result<ExecEvent>>,
) -> std::result::Result<(), Stopped> {
    let (status, mut incoming) = endpoint.stream(Method::POST, &path, Some(body)).await?;
    if !status.is_success() {
        let mut bytes = Vec::new();
        while let Some(frame) = incoming.frame().await {
            match frame {
                Ok(frame) => {
                    if let Ok(data) = frame.into_data() {
                        bytes.extend_from_slice(&data);
                    }
                }
                Err(_) => break,
            }
            if bytes.len() > 1024 * 1024 {
                break;
            }
        }
        let json: Option<Json> = serde_json::from_slice(&bytes).ok();
        return Err(error_of(&endpoint, status, json.as_ref(), &bytes).into());
    }
    let mut reader = ArrayReader::default();
    let mut layout: Option<Layout> = None;
    let mut documents: Vec<Document> = Vec::with_capacity(batch_size.min(10_000));
    loop {
        while let Some(element) = reader.next_element()? {
            if let Some(error) = element.get("error") {
                return Err(error_of(&endpoint, StatusCode::BAD_REQUEST, Some(error), b"").into());
            }
            // Elements without a document only say when it was read, or how many were skipped.
            if let Some(document) = element.get("document") {
                documents.push(Document::from_rest(document, &root, group)?);
                if documents.len() >= batch_size {
                    flush(&mut layout, &mut documents, sender).await?;
                }
            }
        }
        if reader.ended() {
            break;
        }
        match incoming.frame().await {
            Some(Ok(frame)) => {
                if let Ok(data) = frame.into_data() {
                    reader.push(&data);
                }
            }
            Some(Err(e)) => {
                return Err(DriverError::Connection(
                    endpoint.scrub(&format!("the answer was cut off: {e}")),
                )
                .into());
            }
            None => {
                return Err(
                    DriverError::Connection("the answer ended before its end".into()).into(),
                );
            }
        }
    }
    flush(&mut layout, &mut documents, sender).await
}

/// One document, or none.
async fn get_document(
    endpoint: Arc<Endpoint>,
    path: String,
    root: String,
    sender: &mpsc::Sender<Result<ExecEvent>>,
) -> std::result::Result<(), Stopped> {
    let mut client = Client::new(endpoint.clone());
    let response = client.send(Method::GET, &path, None).await?;
    let mut documents = Vec::new();
    if response.status != StatusCode::NOT_FOUND {
        let json = answer(&endpoint, response.status, &response.body)?;
        documents.push(Document::from_rest(&json, &root, false)?);
    }
    let mut layout = None;
    flush(&mut layout, &mut documents, sender).await
}

/// What is said of a write that left when nothing says whether it was applied.
const MAYBE_APPLIED: &str =
    "The write was sent and may have been applied: read the document before writing it again.";

/// An error of a write that left, saying that it may have been applied and keeping what the
/// server said.
fn unsure(error: DriverError) -> DriverError {
    match error {
        DriverError::Connection(message) => {
            DriverError::Connection(format!("{message}. {MAYBE_APPLIED}"))
        }
        DriverError::Other(message) => DriverError::Other(format!("{message}. {MAYBE_APPLIED}")),
        DriverError::Database {
            code,
            message,
            detail,
            hint,
            position,
        } => DriverError::Database {
            code,
            message,
            detail,
            hint: Some(match hint {
                Some(hint) => format!("{hint}. {MAYBE_APPLIED}"),
                None => MAYBE_APPLIED.into(),
            }),
            position,
        },
        DriverError::Decode { type_name, message } => DriverError::Decode {
            type_name,
            message: format!("{message}. {MAYBE_APPLIED}"),
        },
        // It has its own notice.
        DriverError::Cancelled => DriverError::Cancelled,
    }
}

/// Sends a write, once. Only a 4xx says that the server did not apply it: any other error after
/// it left is [`unsure`], Google's own 5xx and a success that cannot be read included.
async fn write(
    endpoint: Arc<Endpoint>,
    write: Write,
    root: String,
    sent: &AtomicBool,
    sender: &mpsc::Sender<Result<ExecEvent>>,
) -> std::result::Result<Option<u64>, Stopped> {
    let mut client = Client::new(endpoint.clone());
    // Connecting is apart: what fails there sent nothing.
    client.connect().await?;
    sent.store(true, Ordering::SeqCst);
    let response = client
        .send(Method::POST, &write.path, Some(write.body))
        .await
        .map_err(unsure)?;
    let json = answer(&endpoint, response.status, &response.body).map_err(|error| {
        if response.status.is_client_error() {
            missing_document(response.status, error)
        } else {
            unsure(error)
        }
    })?;
    if write.created {
        let mut documents = vec![Document::from_rest(&json, &root, false).map_err(unsure)?];
        flush(&mut None, &mut documents, sender)
            .await
            .map_err(|stopped| match stopped {
                Stopped::Failed(error) => Stopped::Failed(unsure(error)),
                other => other,
            })?;
    }
    Ok(write.changes)
}

/// Only an update names a document that must be there: the server's error does not say what to
/// do when it is not.
fn missing_document(status: StatusCode, error: DriverError) -> DriverError {
    match error {
        DriverError::Database {
            code,
            message,
            detail,
            hint: None,
            position,
        } if status == StatusCode::NOT_FOUND => DriverError::Database {
            code,
            message,
            detail,
            hint: Some(
                "update(…) changes a document that is already there; set(…) creates it".into(),
            ),
            position,
        },
        other => other,
    }
}

#[async_trait]
impl Connection for FirestoreConnection {
    fn capabilities(&self) -> &Capabilities {
        &self.capabilities
    }

    async fn execute(&self, _sql: &str, _opts: &ExecOptions) -> Result<EventStream> {
        Err(DriverError::Other(
            "Firestore runs requests, not statements: SpelaionDB's core sends each query as the \
             request it read"
                .into(),
        ))
    }

    async fn execute_request(&self, request: Json, opts: &ExecOptions) -> Result<EventStream> {
        let request = Request::read(&request, &self.root)?;
        let cancelled = Arc::new(Notify::new());
        *self.running.lock().expect("lock poisoned") = Some(cancelled.clone());
        let endpoint = self.endpoint.clone();
        let root = self.root.clone();
        let batch_size = opts.batch_size.max(1);
        // One event at a time: the core's credit decides when the next is read.
        let (sender, receiver) = mpsc::channel::<Result<ExecEvent>>(1);
        tokio::spawn(async move {
            // Whether a write left for the server.
            let sent = AtomicBool::new(false);
            let run = async {
                match request {
                    Request::Query { path, body, group } => {
                        stream_query(endpoint, path, body, root, group, batch_size, &sender)
                            .await
                            .map(|()| None)
                    }
                    Request::Get { path } => get_document(endpoint, path, root, &sender)
                        .await
                        .map(|()| None),
                    Request::Write(request) => write(endpoint, request, root, &sent, &sender).await,
                }
            };
            let outcome = tokio::select! {
                biased;
                () = cancelled.notified() => Err(Stopped::Failed(DriverError::Cancelled)),
                outcome = run => outcome,
            };
            let last = match outcome {
                Ok(rows_affected) => Ok(ExecEvent::Done { rows_affected }),
                // The core stopped reading: nobody is there to tell.
                Err(Stopped::Gone) => return,
                Err(Stopped::Failed(error)) => {
                    if matches!(error, DriverError::Cancelled) && sent.load(Ordering::SeqCst) {
                        let notice = Notice {
                            severity: "WARNING".into(),
                            message: MAYBE_APPLIED.into(),
                        };
                        let _ = sender.send(Ok(ExecEvent::Notice(notice))).await;
                    }
                    Err(error)
                }
            };
            let _ = sender.send(last).await;
        });
        Ok(Box::pin(stream::unfold(
            receiver,
            |mut receiver| async move { receiver.recv().await.map(|event| (event, receiver)) },
        )))
    }

    async fn renew_password(&self, password: Secret) -> Result<()> {
        self.endpoint.renew(&password)
    }

    fn cancel_handle(&self) -> Arc<dyn CancelHandle> {
        Arc::new(Cancel(self.running.clone()))
    }

    async fn server_version(&self) -> Result<String> {
        // The REST API names no version.
        Ok(if self.emulator {
            "Firestore emulator".into()
        } else {
            "Cloud Firestore".into()
        })
    }

    /// Firestore's API keeps nothing open between requests: there is nothing to keep alive and
    /// never a transaction.
    async fn keep_alive(&self) -> Result<KeepAlive> {
        Ok(KeepAlive::Alive)
    }

    async fn current_database(&self) -> Result<Option<String>> {
        Ok(Some(self.database.clone()))
    }

    async fn database_context(&self) -> Result<Option<String>> {
        self.current_database().await
    }

    async fn select_database(&self, database: &str) -> Result<()> {
        if database == self.database || database == self.schema_name() {
            return Ok(());
        }
        Err(DriverError::Other(
            "a Firestore connection opens its own database only".into(),
        ))
    }

    async fn list_databases(&self) -> Result<Vec<String>> {
        Ok(vec![self.database.clone()])
    }

    async fn list_schemas(&self) -> Result<Vec<SchemaInfo>> {
        Ok(vec![SchemaInfo {
            name: self.schema_name().to_string(),
            system: false,
        }])
    }

    async fn list_objects(&self, schema: &str) -> Result<Vec<ObjectInfo>> {
        if schema != self.schema_name() {
            return Ok(Vec::new());
        }
        let mut names = self.collection_ids(MAX_COLLECTIONS).await?;
        names.sort();
        Ok(names
            .into_iter()
            .map(|name| ObjectInfo {
                schema: schema.to_string(),
                name,
                kind: ObjectKind::Collection,
                // A count would read every document: nothing the app runs on its own may.
                estimated_rows: None,
                comment: None,
            })
            .collect())
    }

    async fn describe_table(&self, schema: &str, name: &str) -> Result<TableInfo> {
        let object = self
            .list_objects(schema)
            .await?
            .into_iter()
            .find(|o| o.name == name)
            .ok_or_else(|| DriverError::Other(format!("there is no collection {name}")))?;
        Ok(TableInfo {
            object,
            // A collection has no fixed fields.
            columns: Vec::new(),
            primary_key: Vec::new(),
            indexes: Vec::new(),
            foreign_keys: Vec::new(),
            constraints: Vec::new(),
        })
    }

    async fn list_columns(&self, _schema: &str) -> Result<Vec<SchemaColumn>> {
        // A collection has no fixed fields, and reading a sample of each would read data.
        Ok(Vec::new())
    }
}

struct Cancel(Arc<Mutex<Option<Arc<Notify>>>>);

#[async_trait]
impl CancelHandle for Cancel {
    async fn cancel(&self) -> Result<()> {
        // `notify_one` keeps the wake-up if the request has not started waiting yet. Dropping
        // the request closes its connection.
        if let Some(running) = self.0.lock().expect("lock poisoned").as_ref() {
            running.notify_one();
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const ROOT: &str = "projects/p/databases/(default)/documents";

    #[test]
    fn paths_stay_under_the_database_and_are_encoded() {
        assert_eq!(url_path(ROOT, ROOT).unwrap(), format!("/v1/{ROOT}"));
        assert_eq!(
            url_path(&format!("{ROOT}/users/a b?c#d%e/orders"), ROOT).unwrap(),
            format!("/v1/{ROOT}/users/a%20b%3Fc%23d%25e/orders")
        );
        assert!(url_path("projects/q/databases/(default)/documents/users", ROOT).is_none());
        assert!(url_path(&format!("{ROOT}x/users"), ROOT).is_none());
        assert!(url_path(&format!("{ROOT}/users/../x"), ROOT).is_none());
        assert!(url_path(&format!("{ROOT}//x"), ROOT).is_none());
    }

    #[test]
    fn a_request_is_read_and_checked() {
        let query = json!({"runQuery": {"parent": ROOT, "structuredQuery": {
            "from": [{"collectionId": "orders", "allDescendants": true}]}}});
        let Request::Query { path, body, group } = Request::read(&query, ROOT).unwrap() else {
            panic!("a query");
        };
        assert_eq!(path, format!("/v1/{ROOT}:runQuery"));
        assert!(group);
        assert_eq!(
            serde_json::from_str::<Json>(&body).unwrap(),
            json!({"structuredQuery": {"from": [{"collectionId": "orders", "allDescendants": true}]}})
        );
        let get = json!({"get": {"name": format!("{ROOT}/users/alice")}});
        assert!(matches!(Request::read(&get, ROOT), Ok(Request::Get { .. })));
        for refused in [
            json!({"get": {"name": ROOT}}),
            json!({"get": {"name": "projects/x/databases/(default)/documents/a/b"}}),
            json!({"runQuery": {"parent": ROOT}}),
            json!({"commit": {}}),
            json!({"get": {"name": format!("{ROOT}/a/b")}, "runQuery": {}}),
        ] {
            assert!(Request::read(&refused, ROOT).is_err(), "{refused}");
        }
    }

    #[test]
    fn a_write_is_read_and_checked() {
        let name = format!("{ROOT}/users/alice");
        let written = |request: Json| match Request::read(&request, ROOT) {
            Ok(Request::Write(write)) => write,
            Ok(_) => panic!("{request} is a write"),
            Err(error) => panic!("{request}: {error}"),
        };
        let update = json!({"update": {"name": name, "fields": {}}, "updateMask": {"fieldPaths": []},
                            "currentDocument": {"exists": true}});
        let write = written(json!({"commit": {"writes": [update]}}));
        assert_eq!(write.path, format!("/v1/{ROOT}:commit"));
        assert_eq!(
            serde_json::from_str::<Json>(&write.body).unwrap(),
            json!({"writes": [update]})
        );
        assert_eq!((write.changes, write.created), (Some(1), false));
        // What the server works out goes as it came.
        let mut counted = update.clone();
        counted["updateTransforms"] =
            json!([{"fieldPath": "n", "increment": {"integerValue": "1"}}]);
        let write = written(json!({"commit": {"writes": [counted]}}));
        assert_eq!(
            serde_json::from_str::<Json>(&write.body).unwrap(),
            json!({"writes": [counted]})
        );
        assert_eq!(write.changes, Some(1));
        // Nobody says whether what is deleted was there.
        let write = written(json!({"commit": {"writes": [{"delete": name}]}}));
        assert_eq!(write.changes, None);
        let write = written(json!({"create": {"parent": name, "collectionId": "a b",
                                              "document": {"fields": {}}}}));
        assert_eq!(write.path, format!("/v1/{ROOT}/users/alice/a%20b"));
        assert_eq!(write.body, r#"{"fields":{}}"#);
        assert!(write.created);

        let elsewhere = "projects/x/databases/(default)/documents/a/b";
        for refused in [
            json!({"commit": {}}),
            json!({"commit": {"writes": []}}),
            json!({"commit": {"writes": [{"delete": name}], "transaction": "t"}}),
            json!({"commit": {"writes": [{"delete": elsewhere}]}}),
            json!({"commit": {"writes": [{"delete": name}, {"delete": elsewhere}]}}),
            json!({"commit": {"writes": [{"update": {"name": elsewhere, "fields": {}}}]}}),
            json!({"commit": {"writes": [{"update": {"fields": {}}}]}}),
            json!({"commit": {"writes": [{"delete": ROOT}]}}),
            json!({"commit": {"writes": [{"delete": name, "update": {"name": name}}]}}),
            json!({"commit": {"writes": [{"transform": {"document": name}}]}}),
            json!({"commit": {"writes": [{"delete": name, "updateTransforms": [
                {"fieldPath": "a", "setToServerValue": "REQUEST_TIME"}]}]}}),
            json!({"commit": {"writes": [{"update": {"name": name}, "updateTransforms": []}]}}),
            json!({"commit": {"writes": [{"update": {"name": name}, "updateTransforms": {}}]}}),
            json!({"create": {"parent": ROOT, "collectionId": "a"}}),
            json!({"create": {"parent": ROOT, "collectionId": "a/b/c", "document": {"fields": {}}}}),
            json!({"create": {"parent": ROOT, "collectionId": "..", "document": {"fields": {}}}}),
            json!({"create": {"parent": "projects/x/databases/d/documents", "collectionId": "a",
                              "document": {"fields": {}}}}),
        ] {
            assert!(Request::read(&refused, ROOT).is_err(), "{refused}");
        }
    }

    #[test]
    fn database_names_are_checked() {
        assert!(database_name("projects/p/databases/(default)").is_some());
        assert!(database_name("p").is_none());
        assert!(database_name("projects/p/databases/d/documents").is_none());
        assert!(database_name("projects/p q/databases/d").is_none());
    }
}
