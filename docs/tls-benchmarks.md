# TLS 1.3 Streams benchmarks

Build with Go 1.25+ (`make build`). TLS is opt-in. Plaintext retains the native
rueidis TCP dialer. With TLS enabled, one `internal/tlsbench` recorder is shared
by every client in a command invocation. The rueidis v1.0.79 `DialCtxFn` runs
before its built-in TLS branch and returns an already secured connection. Its
multiplexed connections, blocking pool and replacement connections all use this
hook, with the original context and `net.Dialer`. No second TLS layer is added.
Consumer group setup, XADD, XREADGROUP, XACK, stream housekeeping, and the
producer's optional WAIT path therefore use the same verified transport.

## Connection options

| Option | Meaning |
| --- | --- |
| `--tls` | Enable verified TLS and handshake measurements, even with no explicit group. |
| `--tls-cacert ca.pem` | Trust this CA PEM; omitted uses system roots. |
| `--tls-cert client.pem --tls-key client.key` | Client certificate/key pair for mTLS. |
| `--tls-server-name redis.example.net` | Certificate hostname and SNI; defaults to `--h`, preserved when DNS resolves to IPs. |
| `--tls-groups X25519` | Strict classical-only group. |
| `--tls-groups X25519MLKEM768` | Strict hybrid-only group; no classical fallback. |
| `--tls-version TLSv1.3` | Set both minimum and maximum protocol to TLS 1.3. |
| `--tls-ciphersuites TLS_AES_128_GCM_SHA256` | Reject a connection if its negotiated TLS 1.3 suite differs. |
| `--tls-percentiles 50,95,99,99.9,100` | Select handshake latency quantiles; tails require enough observations. |

A comma-separated list of the two supported groups allows either group; use a
single group for comparisons. Unknown/duplicate groups, unsupported suite names,
invalid versions, and invalid/duplicate percentiles fail explicitly. TLS options
without `--tls` also fail. Explicit groups or an expected suite imply exact TLS
1.3 if no version is supplied. Ordinary `--tls` leaves Go's protocol/group
defaults intact. The common module also accepts exact `TLSv1.2` for ordinary TLS,
but rejects it together with explicit groups or a TLS 1.3 suite expectation.
There is no insecure verification mode.

Go does not expose TLS 1.3 cipher suite preference configuration. The suite flag
checks the negotiated result; it is not a cipher preference list. Configure an
identical single TLS 1.3 suite on the server for matched runs. A mismatch closes
the connection before any Redis command is sent.

## Matched commands against an existing server

Use an existing, dedicated benchmark endpoint whose Redis build supports
`tls-groups` and whose TLS library supports X25519MLKEM768. The strict integration job tests the
negotiated group against a single-group Redis fixture. Verify the TLS library
used by the actual endpoint. Keep the same endpoint, topology,
verified classical certificate, AEAD, session policy and workload for both runs.
For this example, the server must allow both groups, exact TLS 1.3 and the single
suite `TLS_AES_128_GCM_SHA256`. Have its operator record these settings; the
benchmark does not reconfigure the server.

These Bash commands preload 20,000 messages and then measure group delivery and
acknowledgment, using separate empty namespaces of equal length for each group:

```bash
HOST=redis.example.net
PORT=6380
CA=/path/to/ca.pem
# Set a new equal-length trial identifier for each repetition.
TRIAL=trial01
TLS=(--tls --h "$HOST" --p "$PORT" --tls-cacert "$CA"
     --tls-version TLSv1.3 --tls-ciphersuites TLS_AES_128_GCM_SHA256
     --tls-percentiles 50,95,99,99.9,100)
# For a server requiring mTLS, add the same credentials for both runs:
# TLS+=(--tls-cert /path/to/client.pem --tls-key /path/to/client.key)

for TAG in c h; do
  GROUP=X25519
  if [[ "$TAG" == h ]]; then GROUP=X25519MLKEM768; fi
  PREFIX="${TRIAL}-${TAG}:"
  ./openstreaming-benchmark producer "${TLS[@]}" --tls-groups "$GROUP" \
    --c 4 --keyspace-len 4 --n 20000 --d 100 --random-seed 12345 \
    --stream-prefix "$PREFIX" --stream-maxlen 10000000 \
    --json-out-file "${TRIAL}-${TAG}-producer.json"
  ./openstreaming-benchmark consumer "${TLS[@]}" --tls-groups "$GROUP" \
    --keyspace-len 4 --consumers-per-stream-min 1 --consumers-per-stream-max 1 \
    --n 20000 --stream-read-count 1 --stream-read-block-ms 1000 \
    --random-seed 12345 --stream-prefix "$PREFIX" \
    --json-out-file "${TRIAL}-${TAG}-consumer.json"
done
```

Consumer setup destroys/recreates its named consumer groups, as in the original
workload. Use dedicated stream prefixes. Repeat the matched pair, alternate its
order, and use fresh prefixes. `--random-seed` now feeds the workload generators
and is included in results. Add the same `--a` authentication to both commands
when needed; passwords and private-key/certificate paths are excluded from JSON
workload metadata.

## Workload scenarios

Apply each scenario identically to both group selections above:

* **Connection-heavy ingestion:** producer `--c 200 --keyspace-len 200 --n 200`
  creates many clients with one message each. This yields startup handshake
  samples; it is not a pure TLS benchmark because Redis setup also happens.
* **Long-lived ingestion:** producer `--c 4 --keyspace-len 4 --n 2000000
  --stream-maxlen 10000000`. Handshakes should be rare after setup. For replica
  acknowledgment, add the same `--wait-replicas 1 --wait-replicas-timeout-ms 1000`
  to both runs, against a topology with a replica.
* **Blocking consumers:** use `--stream-read-block-ms 1000` and fixed consumer
  counts. For a live producer/consumer test, start the consumer with
  `--loop --test-time 60s --n 10000`, then the producer on the same prefix with
  `--loop --test-time 60s --n 10000 --rps 1000`. Here `--n` bounds the datapoint
  buffer and the loop/timer controls run length. `--stream-read-block-ms 0`
  means block indefinitely in Redis; cancellation still shuts down the run.
* **Reconnect disruption:** on a dedicated endpoint, select a benchmark
  connection ID from `redis-cli ... CLIENT LIST` and close that exact connection
  with `redis-cli ... CLIENT KILL ID "$BENCHMARK_CLIENT_ID"`. Apply the same
  disruption schedule to each group. The integration test below performs a
  deterministic forced disconnect on disposable instances and verifies XADD,
  group delivery, XACK accounting, and an empty pending list afterward.

A physical connection may be a startup connection, a lazy blocking-pool
expansion, a cluster connection, or a replacement. **Handshake counts are not
logical reconnect counts.** Rueidis can also probe topology on initialization.
The report intentionally makes no inferred reconnect count. Cluster-discovered
connections inherit the same hook and certificate name; their certificates must
validate for that name (or the chosen `--tls-server-name`). Cluster redirect and
failover topologies are not covered by the standalone integration tests.

## Reading results

On completion, Ctrl-C, or a terminal setup/connection error, workers are canceled
and clients are closed before printing TLS results to stderr. On terminal errors,
partial statistics appear before Cobra's error and nonzero exit. `--json-out-file`
adds the same snapshot under `TLS`; terminal errors appear in `Error`. A failure
to write JSON still leaves the terminal TLS report. Invalid flags/CA files fail
before a recorder exists, so there are no connection observations to report.

Handshake latency is measured around TLS only, after TCP connects and before
Redis initialization. It uses microseconds and is separate from the existing
millisecond command histograms. Commands delayed by reconnects still include
that delay in their end-to-end command latency. Do not subtract quantiles from
each other. Startup, steady throughput, and deliberate disruption runs answer
different questions.

The shared report contains:

* Requested groups, exact version, and expected suite separately from the first
  successful handshake's negotiated protocol, group, suite and certificate key
  algorithm. Go 1.25 exposes the negotiated group; absent evidence is reported as
  `unavailable`, never inferred from the request. The strict single-group Redis
  fixtures provide independent endpoint evidence for both groups.
* Full and resumed successful handshakes, failed handshakes, TCP failures and
  suite mismatches. Client session caching is disabled, so these CLI runs use
  full handshakes. A completed handshake rejected by the suite check is counted
  as a completed TLS handshake **and** as a suite mismatch; it never becomes a
  usable Redis connection.
* Overall observations, maximum latency, selected percentiles and one-second
  outcome buckets (the common module retains 60 seconds of buckets and reports
  omitted outcomes). TCP failures are counted separately from TLS observations.
* Sample-aware tails: p99 needs at least 100 successful handshakes, p99.9 needs
  1,000, and p99.99 needs 10,000. Insufficient samples produce `N/A` in text and
  `null` in JSON. The observed maximum is separate from percentile estimates.

`Environment` records the Go toolchain, architecture, Go TLS implementation,
rueidis version, revision, session policy and workload flags. Once per TLS run,
`INFO server` is recorded outside the command hot path; an ACL denial is recorded
as unavailable metadata and does not prevent the workload. Keep server-side
`redis-server --version`, `openssl version -a`, provider configuration, Redis
TLS settings, topology/CPU details and the certificate fingerprint alongside the
JSON files. The client cannot discover the server's linked OpenSSL/provider
configuration reliably from a TLS connection. Negotiated details summarize the
first successful connection, not a census of every server in a cluster.

`Totals.errors` counts failed workload operations; `Totals.redis_errors` counts
those with Redis error replies. Transport failures remain separately visible in
`TLS`. `CmdRateTs` records attempted command types, including unsuccessful reads;
consumer message totals count acknowledged entries. The benchmark does not
claim exactly-once processing: disconnecting after server delivery but before
XACK can leave pending entries, and there is no XAUTOCLAIM recovery workload.
The reconnect test pins `GOMAXPROCS=1` (one pipeline connection per client,
plus the separate blocking pool), disconnects between completed deliveries and
waits for read-only readiness before the next write. This isolates replacement
from random selection among stale multiplexed connections and from pending-entry
recovery. With multiple pipeline connections, an idle closed connection may
surface a command error on first reuse.

## Tests

The repository uses Go's standard `testing` package. Tests generate a fresh
ECDSA CA and certificate in each temporary directory and launch isolated Redis
processes on dynamically allocated loopback ports; no existing data is touched.

```bash
# Basic checks; integration cases skip if Redis is unavailable.
make test

# Require the complete matrix against a TLS/group-capable Redis build.
REDIS_SERVER=/absolute/path/to/redis-server TLSBENCH_REQUIRE_GROUPS=1 make test
```

The strict CI job builds Redis commit `58954a2` with Debian 13 OpenSSL. Coverage includes
classical and hybrid verified mTLS, incompatible groups, bad hostname/CA,
missing client credentials, suite mismatch, ordinary TLS, plaintext, CLI flags,
partial error reports, blocking-pool creation, and forced connection replacement
with genuine Streams operations. `internal/tlsbench` separately tests the shared
measurement module. These are correctness tests, not published performance
results or proof of behavior on every Redis/proxy/cluster deployment.
