package bridge

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"strconv"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// gatewayAPIs is the cluster message's apis for Apache Iggy's Kafka gateway
// 0.2.0, exactly as the website's host sends it.
const gatewayAPIs = `{"name":"iggy-kafka-gateway-0.2.0","features":false,"maxFrameBytes":8388608,"keys":[` +
	`{"key":0,"min":3,"max":9,"advertisedMin":0},{"key":1,"min":4,"max":12},{"key":2,"min":1,"max":7},` +
	`{"key":3,"min":0,"max":9},{"key":8,"min":2,"max":9},{"key":9,"min":1,"max":9},{"key":10,"min":0,"max":4},` +
	`{"key":11,"min":0,"max":9},{"key":12,"min":0,"max":4},{"key":13,"min":0,"max":5},{"key":14,"min":0,"max":5},` +
	`{"key":15,"min":0,"max":6},{"key":16,"min":0,"max":5},{"key":18,"min":0,"max":3},{"key":19,"min":2,"max":5},` +
	`{"key":20,"min":1,"max":5},{"key":22,"min":0,"max":5},{"key":32,"min":1,"max":4},{"key":33,"min":0,"max":2},` +
	`{"key":37,"min":0,"max":3},{"key":42,"min":0,"max":2},{"key":44,"min":0,"max":1},{"key":47,"min":0,"max":0},` +
	`{"key":60,"min":0,"max":2}]}`

// pairRaw pairs a host whose hello offers apiTables or not, and sends one
// cluster message with apis ("" for none). It returns the socket and the
// welcome's raw bytes.
func pairRaw(t *testing.T, wsAddr string, offer bool, apis string) (*websocket.Conn, []byte) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	h := http.Header{}
	h.Set("Origin", "http://localhost:4321")
	c, _, err := websocket.Dial(ctx, "ws://"+wsAddr+"/", &websocket.DialOptions{HTTPHeader: h})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { c.CloseNow() })
	hello := `{"type":"hello","protocolVersion":4,"token":"` + code + `","kafkaBaseline":"kafka-4.4-stable"`
	if offer {
		hello += `,"apiTables":true`
	}
	if err := c.Write(ctx, websocket.MessageText, []byte(hello+"}")); err != nil {
		t.Fatal(err)
	}
	_, w, err := c.Read(ctx)
	if err != nil {
		t.Fatal(err)
	}
	cluster := `{"type":"cluster","brokers":[{"id":"gateway-1","nodeId":1,"alive":true}],"controllerId":1`
	if apis != "" {
		cluster += `,"apis":` + apis
	}
	if err := c.Write(ctx, websocket.MessageText, []byte(cluster+"}")); err != nil {
		t.Fatal(err)
	}
	// Keep reading so ticks and conn events never block the bridge.
	go func() {
		for {
			if _, _, err := c.Read(context.Background()); err != nil {
				return
			}
		}
	}()
	return c, w
}

// apiVersionKeys dials broker 1 and returns its ApiVersions v3 key ranges.
func apiVersionKeys(t *testing.T, addr string) map[int16][2]int16 {
	t.Helper()
	var c net.Conn
	waitFor(t, "broker listener", func() bool {
		var err error
		c, err = net.DialTimeout("tcp", addr, 200*time.Millisecond)
		return err == nil
	})
	defer c.Close()
	req := kmsg.NewPtrApiVersionsRequest()
	req.Version = 3
	req.ClientSoftwareName, req.ClientSoftwareVersion = "t", "1"
	if _, err := c.Write(kmsg.NewRequestFormatter(kmsg.FormatterClientID("cli")).AppendRequest(nil, req, 1)); err != nil {
		t.Fatal(err)
	}
	_, rest := readFrame(t, c)
	resp := kmsg.NewPtrApiVersionsResponse()
	resp.Version = 3
	if err := resp.ReadFrom(rest); err != nil {
		t.Fatal(err)
	}
	got := map[int16][2]int16{}
	for _, k := range resp.ApiKeys {
		got[k.ApiKey] = [2]int16{k.MinVersion, k.MaxVersion}
	}
	return got
}

// The served API table end to end: a host that offers apiTables is told so
// and its cluster message's apis is what the listener serves; a host that
// does not offer it is not told, and apis it sends anyway is ignored (the
// Kafka table, as a 2.0.x bridge serves); a host that offers it but sends no
// apis gets the Kafka table; a host leaving resets the table.
func TestServedAPITable(t *testing.T) {
	base := freePort(t)
	b, err := New(Options{WSPort: 0, BasePort: base, Code: code, Version: "test", Tick: time.Hour, NoTables: true})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	runErr := make(chan error, 1)
	go func() { runErr <- b.Run(ctx) }()
	defer func() {
		cancel()
		<-runErr
	}()
	addr := "127.0.0.1:" + strconv.Itoa(base)

	for _, c := range []struct {
		name  string
		offer bool
		apis  string
		keys  int
	}{
		{"offered, gateway apis", true, gatewayAPIs, 23},
		{"offered, no apis: reset when the host left", true, "", 39},
		{"not offered, apis ignored", false, gatewayAPIs, 39},
		{"offered, gateway apis again", true, gatewayAPIs, 23},
	} {
		t.Run(c.name, func(t *testing.T) {
			waitFor(t, "pairing slot", b.SlotFree)
			host, w := pairRaw(t, b.Addr(), c.offer, c.apis)
			var welcome struct {
				ProtocolVersion int   `json:"protocolVersion"`
				APITables       *bool `json:"apiTables"`
			}
			if json.Unmarshal(w, &welcome) != nil || welcome.ProtocolVersion != 4 || (welcome.APITables != nil) != c.offer {
				t.Fatalf("welcome %s", w)
			}
			got := apiVersionKeys(t, addr)
			if len(got) != c.keys {
				t.Fatalf("served %d keys, want %d: %v", len(got), c.keys, got)
			}
			if c.keys == 23 && (got[0] != [2]int16{0, 9} || got[18] != [2]int16{0, 3}) {
				t.Fatalf("Produce %v ApiVersions %v", got[0], got[18])
			}
			host.CloseNow()
			waitFor(t, "listener closed", func() bool { return !canDial(addr) })
		})
	}
}
