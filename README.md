# monedula-sim-bridge

[![CI](https://github.com/monedula-dev/monedula-sim-bridge/actions/workflows/ci.yml/badge.svg)](https://github.com/monedula-dev/monedula-sim-bridge/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/monedula-dev/monedula-sim-bridge)](https://github.com/monedula-dev/monedula-sim-bridge/releases)
[![Go Reference](https://pkg.go.dev/badge/github.com/monedula-dev/monedula-sim-bridge/v2.svg)](https://pkg.go.dev/github.com/monedula-dev/monedula-sim-bridge/v2)
[![License: Apache 2.0](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)

A small local program that lets stock Apache Kafka® clients (the console tools, Java, Go and other client libraries) talk to the [Kafka Simulator](https://monedula.dev/kafka-simulator/) running in your browser, as if it were a real cluster.

**Documentation:** [monedula.dev/flock/docs/sim-bridge](https://monedula.dev/flock/docs/sim-bridge/)

- [Connect your first app](https://monedula.dev/flock/docs/sim-bridge/tutorials/connect-your-first-app/): run the bridge, pair it with the playground and produce and consume
- [Use the Java client](https://monedula.dev/flock/docs/sim-bridge/how-to/use-the-java-client/), [Run a consumer group](https://monedula.dev/flock/docs/sim-bridge/how-to/run-a-consumer-group/), [Create topics](https://monedula.dev/flock/docs/sim-bridge/how-to/create-topics/) and [Watch a client fail over](https://monedula.dev/flock/docs/sim-bridge/how-to/watch-a-client-fail-over/) when you kill a broker on the canvas
- [How it works](https://monedula.dev/flock/docs/sim-bridge/concepts/how-it-works/), [Security](https://monedula.dev/flock/docs/sim-bridge/concepts/security/) and [Limits](https://monedula.dev/flock/docs/sim-bridge/concepts/limits/)
- [Command-line flags](https://monedula.dev/flock/docs/sim-bridge/reference/cli/), [Supported APIs](https://monedula.dev/flock/docs/sim-bridge/reference/supported-apis/), [Error codes](https://monedula.dev/flock/docs/sim-bridge/reference/error-codes/) and [Compatibility](https://monedula.dev/flock/docs/sim-bridge/reference/compatibility/)

## Install

```bash
go install github.com/monedula-dev/monedula-sim-bridge/v2/cmd/monedula-sim-bridge@latest
```

Version 2 moved the module path to `github.com/monedula-dev/monedula-sim-bridge/v2`; the old path installs 1.0.x only.

Prebuilt archives for Linux, macOS and Windows are on the [releases page](https://github.com/monedula-dev/monedula-sim-bridge/releases), with cosign-signed checksums and an SBOM per archive; [SECURITY.md](SECURITY.md) shows how to verify them.

## Try it

```bash
monedula-sim-bridge
```

It prints a six-character pairing code. In the Kafka Simulator, open free play, choose **Connect your apps** and enter the code. Then point any client at the bridge:

```
bootstrap.servers=127.0.0.1:19092
```

[Connect your first app](https://monedula.dev/flock/docs/sim-bridge/tutorials/connect-your-first-app/) walks through it.

The bridge listens on 127.0.0.1 only, accepts the browser only from the simulator's own origins and with the pairing code, makes no outbound connections and writes no files ([Security](https://monedula.dev/flock/docs/sim-bridge/concepts/security/)). The WebSocket messages between the bridge and the simulator are specified in [docs/protocol-v4.md](docs/protocol-v4.md), and the table additions of version 5, with the served API tables (for Apache Iggy's Kafka gateway; at version 4 as well), in [docs/protocol-v5.md](docs/protocol-v5.md).

## Read the simulator's tables

When the playground serves Apache Iceberg tables (a streamhouse setup), the bridge also serves them read-only to stock engines: an Iceberg REST catalog on `http://127.0.0.1:19181` and the tables' files from memory on an S3-compatible endpoint, `http://127.0.0.1:19182`. Both answer only requests addressed to `127.0.0.1` or `localhost` that carry no `Origin` header, so web pages cannot read them.

```sql
-- DuckDB
ATTACH 'sim' AS lake (TYPE iceberg, ENDPOINT 'http://127.0.0.1:19181', AUTHORIZATION_TYPE 'none');
SELECT count(*) FROM lake."lkc-sim".orders;
```

```python
# PyIceberg
from pyiceberg.catalog import load_catalog
load_catalog("sim", type="rest", uri="http://127.0.0.1:19181").load_table(("lkc-sim", "orders")).scan().to_arrow()
```

`--catalog-port`, `--s3-port` and `--tables-max-bytes` (default 256 MiB) adjust them; `--no-tables` keeps them closed. Writes are refused. Byte sizes differ between the playground and the served files.

When the playground has a Confluent Lightning Table (the Confluent Tableflow setup), the bridge also answers SQL in the shape of Confluent's Lightning Tables query API, over plain HTTP on `http://127.0.0.1:19184` (`--lightning-port`; `--no-lightning` keeps it closed). It is a simulator emulation: each statement goes to the tab, which answers with its Query tab's query on the frame it shows. Confluent's JDBC driver forces `https://` and cannot connect; curl and scripts can:

```bash
curl -X POST http://127.0.0.1:19184/query/v1 -H "Content-Type: application/json" -u sim:sim \
  -d '{"catalog_name":"env-sim","database_name":"lkc-sim","query":"SELECT key, ts FROM orders LIMIT 5"}'
```

## Building from source

With Go 1.26 or newer:

```bash
git clone https://github.com/monedula-dev/monedula-sim-bridge.git
cd monedula-sim-bridge
go build ./cmd/monedula-sim-bridge
go test ./...
```

`verify/` is a separate module that reads every encoded table back with [apache/iceberg-go](https://github.com/apache/iceberg-go) (`cd verify && go test ./...`), so iceberg-go never reaches the binary; `verify/engines/check.sh` does the same with PyIceberg and DuckDB in Docker.

## Contributing and security

Report bugs and request features in [GitHub issues](https://github.com/monedula-dev/monedula-sim-bridge/issues). Read [SECURITY.md](SECURITY.md) before reporting a vulnerability. [CHANGELOG.md](CHANGELOG.md) lists the changes in each release, and [RELEASING.md](RELEASING.md) how a release is cut.

## License

monedula-sim-bridge is licensed under the Apache License 2.0; see [LICENSE](LICENSE).

Apache Kafka, Kafka and the Kafka logo are trademarks of The Apache Software Foundation. monedula-sim-bridge is an independent project that works with Apache Kafka clients; it is not affiliated with, endorsed by or sponsored by the Apache Software Foundation.
