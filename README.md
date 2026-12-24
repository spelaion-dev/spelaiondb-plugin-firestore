# spelaiondb-plugin-firestore

Google Cloud Firestore for [SpelaionDB](https://github.com/spelaion-dev/spelaiondb), the desktop
database client. The engine's driver, served to SpelaionDB as a plugin.

SpelaionDB's engines are programs it starts and talks to over their standard input and output
(its ADR-041). This is the one for Firestore. It is built here, in its own repository, and
SpelaionDB pins by hash the exact release it was tested with (its ADR-042, ADR-055).

- **Protocol:** [SpelaionDB's plugin protocol](https://github.com/spelaion-dev/spelaiondb/blob/dev/docs/plugin-protocol.md),
  version 1.5. Experimental until SpelaionDB 1.0.
- **Engine:** `firestore`, over Firestore's REST API (v1), with `hyper` and rustls. The
  connection's database is `projects/<project>/databases/<database>`.
  - **Queries are SpelaionDB's.** Its core reads what the user types (the query builder of
    Firestore's libraries: `collection("users").where("age", ">=", 18).orderBy("age").limit(50)`,
    `collectionGroup(…)`, `doc(…)`) and sends this plugin the exact request it checked: a
    `runQuery` body or a document's name, always under the connection's database (ADR-056).
  - **Writes are of one document each:** `doc(…).set(…)`, `.update(…)` and `.delete()` arrive as
    the body of a `commit`, `collection(…).add(…)` as a new document whose id the server gives
    and the answer shows. An update may carry what the server works out (`updateTransforms`: its
    time, increments, elements of a list). A write is sent once: if its answer is lost, the error says that it
    may have been applied.
  - **Credentials are SpelaionDB's.** On Google's host the password is an access token the core
    gives: one it signed with a service account key, or a user's token from gcloud; the core
    sends a new one before it expires (`renew_password`, ADR-095). This plugin reads no key
    file, no `GOOGLE_APPLICATION_CREDENTIALS`, no gcloud configuration and no metadata server.
    The emulator gets no credential (`Bearer owner`).
  - Results stream as Firestore sends them, read only as fast as SpelaionDB asks for rows: one
    row per document, `_id` first (the path, in a collection group), the fields of the first
    batch as typed columns, and a last column `…` with whatever did not fit.
  - The explorer shows the database and its root collections; opening one shows its first 200
    documents.
- **What it does not do yet:** transactions and batches of writes, read-only connections and agents (ADR-056, point 6),
  subcollections in the explorer, aggregations, cursors and listening to changes. Google itself is not tested here: the tests run against
  Google's own emulator, and Google's mode against the same emulator behind TLS.
- **License:** Apache-2.0.

## Working on it

```bash
ci/services.sh
```

starts the test servers (Google's Firestore emulator from the Google Cloud CLI 594.0.1 image in
Docker, and the same behind a TLS proxy, with its keys). Then

```bash
SPELAION_TEST_FIRESTORE=127.0.0.1:19085 SPELAION_TEST_FIRESTORE_TLS=127.0.0.1:19485 cargo test
```

runs the types, filters, ordering and limits, documents found and missing, collection groups,
batches, writes, the requests refused before they are sent, where credentials may go, Google's mode
over verified TLS with a renewed token, and the protocol's conformance set against this
plugin's own program. Without the variables the tests that need a server are skipped, which
does not count as tested.

To try a build with SpelaionDB, point a development build of it at the program
(`SPELAION_DEV_PLUGIN_FIRESTORE=/path/to/target/debug/spelaiondb-plugin-firestore`, in
SpelaionDB's repository; a release build ignores that variable).

`AGENTS.md` has the rules. Reports and questions go to
[SpelaionDB's issues](https://github.com/spelaion-dev/spelaiondb/issues).
