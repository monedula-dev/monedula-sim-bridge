module github.com/monedula-dev/monedula-sim-bridge

go 1.26.0

toolchain go1.27.4

require (
	github.com/coder/websocket v1.8.15
	github.com/klauspost/compress v1.20.3
	github.com/pierrec/lz4/v4 v4.1.33
	github.com/twmb/franz-go v1.22.3
	github.com/twmb/franz-go/pkg/kadm v1.20.0
	github.com/twmb/franz-go/pkg/kmsg v1.15.1
)

// A go install build of v1.0.0 prints "dev" as its version; use v1.0.1.
retract v1.0.0
