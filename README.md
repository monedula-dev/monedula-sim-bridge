# monedula-sim-bridge

[![CI](https://github.com/monedula-dev/monedula-sim-bridge/actions/workflows/ci.yml/badge.svg)](https://github.com/monedula-dev/monedula-sim-bridge/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/monedula-dev/monedula-sim-bridge)](https://github.com/monedula-dev/monedula-sim-bridge/releases)
[![Go Reference](https://pkg.go.dev/badge/github.com/monedula-dev/monedula-sim-bridge.svg)](https://pkg.go.dev/github.com/monedula-dev/monedula-sim-bridge)
[![License: Apache 2.0](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)

A small local program that lets stock Apache Kafka® clients (the console tools, Java, Go and other client libraries) talk to the [Kafka Simulator](https://monedula.dev/kafka-simulator/) running in your browser, as if it were a real cluster.

**Documentation:** [monedula.dev/flock/docs/sim-bridge](https://monedula.dev/flock/docs/sim-bridge/)

- [Connect your first app](https://monedula.dev/flock/docs/sim-bridge/tutorials/connect-your-first-app/): run the bridge, pair it with the playground and produce and consume
- [Use the Java client](https://monedula.dev/flock/docs/sim-bridge/how-to/use-the-java-client/), [Run a consumer group](https://monedula.dev/flock/docs/sim-bridge/how-to/run-a-consumer-group/), [Create topics](https://monedula.dev/flock/docs/sim-bridge/how-to/create-topics/) and [Watch a client fail over](https://monedula.dev/flock/docs/sim-bridge/how-to/watch-a-client-fail-over/) when you kill a broker on the canvas
- [How it works](https://monedula.dev/flock/docs/sim-bridge/concepts/how-it-works/), [Security](https://monedula.dev/flock/docs/sim-bridge/concepts/security/) and [Limits](https://monedula.dev/flock/docs/sim-bridge/concepts/limits/)
- [Command-line flags](https://monedula.dev/flock/docs/sim-bridge/reference/cli/), [Supported APIs](https://monedula.dev/flock/docs/sim-bridge/reference/supported-apis/), [Error codes](https://monedula.dev/flock/docs/sim-bridge/reference/error-codes/) and [Compatibility](https://monedula.dev/flock/docs/sim-bridge/reference/compatibility/)

## Install

```bash
go install github.com/monedula-dev/monedula-sim-bridge/cmd/monedula-sim-bridge@latest
```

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

The bridge listens on 127.0.0.1 only, accepts the browser only from the simulator's own origins and with the pairing code, makes no outbound connections and writes no files ([Security](https://monedula.dev/flock/docs/sim-bridge/concepts/security/)). The WebSocket messages between the bridge and the simulator are specified in [docs/protocol-v4.md](docs/protocol-v4.md).

## Building from source

With Go 1.26 or newer:

```bash
git clone https://github.com/monedula-dev/monedula-sim-bridge.git
cd monedula-sim-bridge
go build ./cmd/monedula-sim-bridge
go test ./...
```

## Contributing and security

Report bugs and request features in [GitHub issues](https://github.com/monedula-dev/monedula-sim-bridge/issues). Read [SECURITY.md](SECURITY.md) before reporting a vulnerability. [CHANGELOG.md](CHANGELOG.md) lists the changes in each release, and [RELEASING.md](RELEASING.md) how a release is cut.

## License

monedula-sim-bridge is licensed under the Apache License 2.0; see [LICENSE](LICENSE).

Apache Kafka, Kafka and the Kafka logo are trademarks of The Apache Software Foundation. monedula-sim-bridge is an independent project that works with Apache Kafka clients; it is not affiliated with, endorsed by or sponsored by the Apache Software Foundation.
