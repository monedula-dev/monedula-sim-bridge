module github.com/monedula-dev/monedula-sim-bridge/v2

go 1.26.0

toolchain go1.27.5

require (
	github.com/coder/websocket v1.8.16
	github.com/klauspost/compress v1.21.0
	github.com/parquet-go/parquet-go v0.34.0
	github.com/pierrec/lz4/v4 v4.1.35
	github.com/twmb/avro v1.11.0
	github.com/twmb/franz-go v1.22.4
	github.com/twmb/franz-go/pkg/kadm v1.20.1
	github.com/twmb/franz-go/pkg/kmsg v1.15.3
)

require (
	github.com/andybalholm/brotli v1.3.0 // indirect
	github.com/google/uuid v1.6.0 // indirect
	github.com/parquet-go/bitpack v1.1.1 // indirect
	github.com/parquet-go/jsonlite v1.5.7 // indirect
	github.com/twpayne/go-geom v1.6.1 // indirect
	golang.org/x/sys v0.48.0 // indirect
	google.golang.org/protobuf v1.36.12 // indirect
)

// The v1.0.0 retraction belongs to the v1 module path and stays in effect
// from its go.mod at v1.0.1; a retract here would name /v2 versions only.
