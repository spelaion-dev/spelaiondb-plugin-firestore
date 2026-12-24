# SpelaionDB's Firestore plugin — rules for agents

Google Cloud Firestore for [SpelaionDB](https://github.com/spelaion-dev/spelaiondb): the engine's
driver, and a small program that serves it to SpelaionDB over its plugin protocol. Apache-2.0.

**The rules of SpelaionDB's repository apply here** (its `AGENTS.md`: all the code is written
by an agent, the compiler, the tests and CI are the only reviewer; everything in English;
sign-off; one task, one short branch; commit subjects that read well in a changelog). This file
says only what is different in this repository.

## What this is
- `src/`: the driver. It implements `Driver` and `Connection` of `spelaion-driver-api`
  (SpelaionDB's ADR-005) over Firestore's REST API (v1).
  - `http.rs` opens its own connections with `hyper`: to `connect_addr` when it is given (the
    local end of SpelaionDB's tunnel or proxy), never through a system proxy, with TLS verified
    against `host` (`tls.rs`). On Google's host (`verify-full`) the password is an access token
    the core gave, sent as `Authorization: Bearer`; `renew_password` replaces it for the
    requests started after it, and every token ever given is taken out of every error. The
    emulator (`disable`) is sent `Bearer owner` and no secret. `ArrayReader` reads a query's
    answer, one JSON array, element by element as its bytes arrive.
  - `lib.rs`: the request the core sent (`runQuery`, `get`, `commit` or `create`, SpelaionDB's
    ADR-056) is checked
    to stay under the connection's database, and each path segment is percent-encoded
    (`url_path`), before anything is sent. A query's answer is streamed through a channel of
    one event, so the body is read only when SpelaionDB's credit asks for more. `connect` reads
    one document nobody writes to check the address, the credential and the database. **A write is
    sent once**: when its answer is lost, it is cancelled after leaving, or it ends in any
    error that is not a 4xx, what is said is that it may have been applied. Firestore does not
    tell whether a deleted document was there, so a delete counts nothing.
  - `documents.rs`: documents into Arrow by ADR-056's rule: `_id`, the first batch's fields as
    typed columns (integers, doubles, booleans, strings, timestamps; anything else or mixed is
    JSON), and `…` for what does not fit.
- `src/bin/spelaiondb-plugin-firestore.rs`: the program. It hands the driver to
  `spelaion_plugin_sdk::run` and nothing else.
- `tests/firestore.rs`: types, filters, ordering, limits, documents found and missing, collection
  groups, batches, writes and what they leave stored, a write whose answer is lost (against a
  server of the test's own), requests refused before they are sent, where credentials may go, and
  Google's mode over verified TLS with a renewed token, against the emulator. Each test uses a
  project of its own. `tests/conformance.rs`: SpelaionDB's conformance set against this
  program, and `plugin.toml` checked against what the program says of itself.
- `testing/` and `ci/services.sh`: Google's Firestore emulator (the Google Cloud CLI 594.0.1
  `emulators` image) on 19085, and a TLS proxy on 19485 with a certificate for
  `firestore.spelaion.test` (`testing/gen-keys.sh`). Memory is bounded (1 GB and 256 MB).
- `plugin.toml`: the protocol version, the engines and the lowest SpelaionDB of this plugin.

## A plugin is the wire, not the rules
SpelaionDB's core splits, classifies and guards statements, keeps secrets, opens tunnels and
writes the audit (ADR-041 there). A plugin connects, runs what it is sent, cancels, introspects
and loads rows. So, and these are not negotiable (`docs/plugin-protocol.md` in SpelaionDB's
repository, "What a plugin must never do"):

- **Standard output is the protocol and nothing else.** Never `println!`. What must be said
  goes to standard error, a line at a time.
- **The password arrives in `connect` and `renew_password` and is written nowhere**: not to a
  log, an error, a file or the environment.
- **Google's credentials are SpelaionDB's (ADR-095 there).** No Google library, no key file,
  no `GOOGLE_APPLICATION_CREDENTIALS`, no gcloud configuration and no metadata server: only
  the token the core gives. A token goes only to Google's host over verified TLS; the
  emulator never gets one.
- **It runs what it is sent.** It never decides whether a statement is a read, and never
  changes one.
- **Nothing is run again** after a connection is lost.
- **It ends when its standard input closes** (the SDK does this).
- It reads no configuration file, keychain or store of SpelaionDB's, and opens no tunnel: it
  connects to `connect_addr` when it is given one and verifies TLS against `host`.

## The contract comes from SpelaionDB, by tag
`spelaion-driver-api`, `spelaion-dialect`, `spelaion-plugin-sdk` and, for the tests,
`spelaion-plugin-host` are git dependencies on a tag of SpelaionDB's repository
(`plugin-sdk-vX.Y.Z`), all on the same tag. They are not on crates.io.

- **A protocol change is made there first** (the new version, with its tests), then here: move
  the tag, adapt, release. SpelaionDB then moves its pin.
- Arrow must stay the version SpelaionDB uses: batches cross between the two unchanged.
- `plugin.toml`'s `protocol` is what the SDK of that tag speaks; `tests/conformance.rs` fails
  if they differ.

## Releases
Pushing a tag `vX.Y.Z` (the version in `Cargo.toml`) runs the shared release: the four
platforms, each archive with its SHA-256, and notes that carry the pin in the form SpelaionDB's
`plugins.toml` wants. **Nothing is signed and no secret lives in a plugin's repository**: a
release reaches users only when SpelaionDB's repository pins its hashes in a pull request of
its own, whose CI runs SpelaionDB's tests through that exact build (ADR-042 there).

## Branches
`main` is protected: it changes only through pull requests whose CI is green, and cannot be
force-pushed or deleted. A pull request that touches a file in `.github/CODEOWNERS` waits for
an owner. The work is tracked in SpelaionDB's tracker (Plane, project `SDB`): write the item's
identifier in the pull request's description, never in a commit subject.

## Before calling something done
- `cargo fmt --all`, `cargo clippy --all-targets -- -D warnings`, `cargo test` (with the
  engine's server up, where it has one: a test skipped is not a test passed).
- `cargo deny check` if dependencies change.
- A change to how values are written is checked against SpelaionDB too: build the program and
  run SpelaionDB's tests through it (`SPELAION_DEV_PLUGIN_<ENGINE>=<the program>` with a
  development build there).
- If something could not be tested, say so.
