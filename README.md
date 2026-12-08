
[![license](https://img.shields.io/github/license/redis-performance/openstreaming-benchmark.svg)](https://github.com/redis-performance/openstreaming-benchmark)
[![GitHub issues](https://img.shields.io/github/release/redis-performance/openstreaming-benchmark.svg)](https://github.com/redis-performance/openstreaming-benchmark/releases/latest)
[![codecov](https://codecov.io/github/redis-performance/openstreaming-benchmark/branch/main/graph/badge.svg?token=B6ISQSDK3Y)](https://codecov.io/github/redis-performance/openstreaming-benchmark)


# openstreaming-benchmark
make it easy to benchmark distributed streaming systems.


## Installation

### Download Standalone binaries ( no Golang needed )

If you don't have go on your machine and just want to use the produced binaries you can download the following prebuilt bins:

https://github.com/redis-performance/openstreaming-benchmark/releases/latest

| OS | Arch | Link |
| :---         |     :---:      |          ---: |
| Linux   | amd64  (64-bit X86)     | [openstreaming-benchmark-linux-amd64](https://github.com/redis-performance/openstreaming-benchmark/releases/latest/download/openstreaming-benchmark-linux-amd64.tar.gz)    |
| Linux   | arm64 (64-bit ARM)     | [openstreaming-benchmark-linux-arm64](https://github.com/redis-performance/openstreaming-benchmark/releases/latest/download/openstreaming-benchmark-linux-arm64.tar.gz)    |
| Darwin   | amd64  (64-bit X86)     | [openstreaming-benchmark-darwin-amd64](https://github.com/redis-performance/openstreaming-benchmark/releases/latest/download/openstreaming-benchmark-darwin-amd64.tar.gz)    |
| Darwin   | arm64 (64-bit ARM)     | [openstreaming-benchmark-darwin-arm64](https://github.com/redis-performance/openstreaming-benchmark/releases/latest/download/openstreaming-benchmark-darwin-arm64.tar.gz)    |

Here's how bash script to download and try it:

```bash
wget -c https://github.com/redis-performance/openstreaming-benchmark/releases/latest/download/openstreaming-benchmark-$(uname -mrs | awk '{ print tolower($1) }')-$(dpkg --print-architecture).tar.gz -O - | tar -xz

# give it a try
./openstreaming-benchmark --help
```


### Installation in a Golang env

Building requires **Go 1.25 or newer**. The client uses Go's `crypto/tls` and
rueidis v1.0.79; no OpenSSL installation is needed on the client.

```bash
git clone https://github.com/redis-performance/openstreaming-benchmark.git
cd openstreaming-benchmark
make build
make test
```

## Classical and hybrid TLS on an existing Redis Streams server

For a writable benchmark instance that supports both groups, use the same
verified certificate and configure one TLS 1.3 suite on the endpoint. This
example writes a fresh stream prefix for each run. Set `host`, `port`, and `ca`
to the DNS name, TLS port, and CA file for that instance.

```sh
run=$(date +%s)
for group in X25519 X25519MLKEM768; do
  ./openstreaming-benchmark producer --h "$host" --p "$port" --tls --tls-cacert "$ca" \
    --tls-version TLSv1.3 --tls-groups "$group" --tls-ciphersuites TLS_AES_128_GCM_SHA256 \
    --stream-prefix "tls-bench-$run-$group-" --c 1 --n 1000 --json-out-file "$group.json"
done
```

Check the first negotiated group and suite, full handshake count, and sample
count before comparing the latency tails. See [TLS handshake benchmarks](docs/tls-benchmarks.md) for verified TLS/mTLS,
matched classical/hybrid commands against an existing server, result semantics,
and integration tests.
