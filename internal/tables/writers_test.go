package tables

import "testing"

// Every table writer the simulator sends (TablesWriter in the website's
// src/kafka-simulator/bridge/protocol.ts) has a name for the write refusal.
func TestWriterNamesCoverEverySimulatorWriter(t *testing.T) {
	for _, w := range []string{"connectSink", "tableflow", "redpandaIceberg", "aivenIceberg", "ursaTables", ""} {
		if writerNames[w] == "" {
			t.Errorf("writer %q has no name", w)
		}
	}
	if got := writerNames["ursaTables"]; got != "StreamNative Ursa's compaction service" {
		t.Errorf("ursaTables: %q", got)
	}
}
