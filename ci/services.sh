#!/usr/bin/env bash
# Starts what the tests need and waits until it answers: CI runs this before the tests (the
# shared workflow looks for it), and so can you. The emulator answers `Ok` on its root once it
# is ready; so does the TLS front, through it.
set -euo pipefail
cd "$(dirname "$0")/.."
testing/gen-keys.sh
docker compose -f testing/compose.yaml up -d --wait
for _ in $(seq 1 90); do
  curl -sf http://127.0.0.1:19085/ >/dev/null && break
  sleep 1
done
curl -sf http://127.0.0.1:19085/ >/dev/null
for _ in $(seq 1 30); do
  curl -sf --cacert testing/keys/ca.crt --resolve firestore.spelaion.test:19485:127.0.0.1 \
    https://firestore.spelaion.test:19485/ >/dev/null && break
  sleep 1
done
echo "Firestore emulator ready: 127.0.0.1:19085, and over TLS on 127.0.0.1:19485"
