// Command monedula-sim-bridge relays Kafka-protocol requests from clients on
// 127.0.0.1 to a browser-hosted simulator over a WebSocket.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"runtime/debug"
	"strings"
	"syscall"
	"time"

	"github.com/monedula-dev/monedula-sim-bridge/v2/internal/bridge"
	"github.com/monedula-dev/monedula-sim-bridge/v2/internal/lightning"
	"github.com/monedula-dev/monedula-sim-bridge/v2/internal/pairing"
	"github.com/monedula-dev/monedula-sim-bridge/v2/internal/tables"
)

// version is stamped by release builds (GoReleaser: -ldflags
// "-X main.version=1.0.0", the tag without its "v").
var version = "dev"

// buildVersion is the stamped version or, for a `go install ...@v1.0.0`
// build, the module version the Go toolchain recorded (without its "v");
// "dev" otherwise.
func buildVersion() string {
	if version != "dev" {
		return version
	}
	if bi, ok := debug.ReadBuildInfo(); ok && bi.Main.Version != "" && bi.Main.Version != "(devel)" {
		return strings.TrimPrefix(bi.Main.Version, "v")
	}
	return version
}

func validPort(p int) bool { return p >= 1 && p <= 65535 }

// The tick range: 1200 ms is the playground's own step; below 50 ms the host
// would spend its time dispatching.
const (
	minTickMs = 50
	maxTickMs = 1200
)

func main() {
	// A `go install` build has no stamp: resolve the module version once, so
	// --version, the start banner and the playground all see it.
	version = buildVersion()
	wsPort := flag.Int("ws-port", 19190, "WebSocket port for the simulator tab (127.0.0.1 only)")
	basePort := flag.Int("base-port", 19092, "first client port; broker N listens on base-port+N-1 (127.0.0.1 only)")
	tickMs := flag.Int("tick-ms", 1200, "tick interval in ms, 50..1200: the sim time one tick stands for (shorter ticks answer requests sooner; for tests with the headless host)")
	catalogPort := flag.Int("catalog-port", tables.DefaultCatalogPort, "Iceberg REST catalog port for the simulator's tables (127.0.0.1 only)")
	s3Port := flag.Int("s3-port", tables.DefaultS3Port, "S3-compatible port serving the tables' files from memory (127.0.0.1 only)")
	lightningPort := flag.Int("lightning-port", lightning.DefaultPort, "Confluent Lightning Tables query API port (plain HTTP, 127.0.0.1 only)")
	noTables := flag.Bool("no-tables", false, "do not serve the simulator's tables (Iceberg and Lightning): Kafka only")
	noLightning := flag.Bool("no-lightning", false, "do not serve the Lightning Tables query API (the Iceberg tables still are)")
	tablesMaxBytes := flag.Int64("tables-max-bytes", tables.DefaultMaxBytes, "cap on the bytes of table files held in memory")
	showVersion := flag.Bool("version", false, "print the version and exit")
	flag.Parse()

	if *showVersion {
		fmt.Printf("monedula-sim-bridge %s\n", version)
		return
	}
	if !validPort(*wsPort) {
		fmt.Fprintf(os.Stderr, "monedula-sim-bridge: --ws-port %d is not in 1..65535\n", *wsPort)
		os.Exit(2)
	}
	if !validPort(*basePort) {
		fmt.Fprintf(os.Stderr, "monedula-sim-bridge: --base-port %d is not in 1..65535\n", *basePort)
		os.Exit(2)
	}

	if !validPort(*catalogPort) {
		fmt.Fprintf(os.Stderr, "monedula-sim-bridge: --catalog-port %d is not in 1..65535\n", *catalogPort)
		os.Exit(2)
	}
	if !validPort(*s3Port) {
		fmt.Fprintf(os.Stderr, "monedula-sim-bridge: --s3-port %d is not in 1..65535\n", *s3Port)
		os.Exit(2)
	}
	if !validPort(*lightningPort) {
		fmt.Fprintf(os.Stderr, "monedula-sim-bridge: --lightning-port %d is not in 1..65535\n", *lightningPort)
		os.Exit(2)
	}
	if *tablesMaxBytes < 1 {
		fmt.Fprintf(os.Stderr, "monedula-sim-bridge: --tables-max-bytes %d must be positive\n", *tablesMaxBytes)
		os.Exit(2)
	}

	if *tickMs < minTickMs || *tickMs > maxTickMs {
		fmt.Fprintf(os.Stderr, "monedula-sim-bridge: --tick-ms %d is not in %d..%d\n", *tickMs, minTickMs, maxTickMs)
		os.Exit(2)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	// Once the first signal has started the shutdown, restore the default
	// handling so a second Ctrl-C kills a slow shutdown at once.
	go func() {
		<-ctx.Done()
		stop()
	}()

	code := pairing.NewCode()
	b, err := bridge.New(bridge.Options{WSPort: *wsPort, BasePort: *basePort, Code: code, Version: version,
		Tick: time.Duration(*tickMs) * time.Millisecond, Log: os.Stderr,
		NoTables: *noTables, CatalogPort: *catalogPort, S3Port: *s3Port, TablesMaxBytes: *tablesMaxBytes,
		NoLightning: *noLightning, LightningPort: *lightningPort})
	if err != nil {
		fmt.Fprintf(os.Stderr, "monedula-sim-bridge: %v\n", err)
		os.Exit(1)
	}

	fmt.Printf("monedula-sim-bridge %s\n", version)
	fmt.Printf("Pairing code: %s\n", code)
	fmt.Printf("WebSocket:    ws://%s/\n", b.Addr())
	if !*noTables {
		fmt.Printf("Tables:       http://127.0.0.1:%d (Iceberg REST catalog), http://127.0.0.1:%d (S3), once the playground serves tables\n", *catalogPort, *s3Port)
		if !*noLightning {
			fmt.Printf("Lightning:    http://127.0.0.1:%d/query/v1 (Confluent Lightning Tables query API), once the playground serves a Lightning Table\n", *lightningPort)
		}
	}

	if err := b.Run(ctx); err != nil {
		fmt.Fprintf(os.Stderr, "monedula-sim-bridge: %v\n", err)
		os.Exit(1)
	}
}
