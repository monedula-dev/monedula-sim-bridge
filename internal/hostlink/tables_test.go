package hostlink

import (
	"encoding/json"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

// The tables handshake: hello keeps protocolVersion 4 and may offer
// maxProtocolVersion 5; the bridge pairs at 5 with "tables": true only then
// and only with tables on.

func newTablesRig(t *testing.T, tables bool) *rig {
	t.Helper()
	l := New(Options{Code: testCode, BridgeVersion: "0.2.0-dev", BasePort: 19092, Tick: time.Hour, Tables: tables})
	srv := httptest.NewServer(l.Handler())
	t.Cleanup(srv.Close)
	return &rig{link: l, srv: srv, url: "ws" + strings.TrimPrefix(srv.URL, "http")}
}

func welcomeFor(t *testing.T, r *rig, hello HelloMessage) WelcomeMessage {
	t.Helper()
	c, _, err := dial(t, r.url, "http://localhost:4321")
	if err != nil {
		t.Fatal(err)
	}
	send(t, c, hello)
	_, b, err := recv(t, c, 3*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	var w WelcomeMessage
	if err := json.Unmarshal(b, &w); err != nil || w.Type != TypeWelcome {
		t.Fatalf("want welcome, got %s", b)
	}
	if raw := string(b); !w.Tables && strings.Contains(raw, `"tables"`) {
		t.Fatalf("a version 4 welcome carries tables: %s", raw)
	}
	return w
}

func TestV4HelloPairsAtV4(t *testing.T) {
	r := newTablesRig(t, true)
	w := welcomeFor(t, r, HelloMessage{Type: TypeHello, ProtocolVersion: 4, Token: testCode})
	if w.ProtocolVersion != 4 || w.Tables {
		t.Fatalf("got version %d tables %v, want 4 without tables", w.ProtocolVersion, w.Tables)
	}
}

func TestMaxVersion5PairsAtV5WithTables(t *testing.T) {
	r := newTablesRig(t, true)
	w := welcomeFor(t, r, HelloMessage{Type: TypeHello, ProtocolVersion: 4, MaxProtocolVersion: 5, Token: testCode})
	if w.ProtocolVersion != 5 || !w.Tables {
		t.Fatalf("got version %d tables %v, want 5 with tables", w.ProtocolVersion, w.Tables)
	}
}

func TestNoTablesPairsAtV4(t *testing.T) {
	r := newTablesRig(t, false)
	w := welcomeFor(t, r, HelloMessage{Type: TypeHello, ProtocolVersion: 4, MaxProtocolVersion: 5, Token: testCode})
	if w.ProtocolVersion != 4 || w.Tables {
		t.Fatalf("got version %d tables %v, want 4 without tables", w.ProtocolVersion, w.Tables)
	}
}

func TestHelloVersion5IsRefused(t *testing.T) {
	r := newTablesRig(t, true)
	c, _, err := dial(t, r.url, "http://localhost:4321")
	if err != nil {
		t.Fatal(err)
	}
	send(t, c, HelloMessage{Type: TypeHello, ProtocolVersion: 5, MaxProtocolVersion: 5, Token: testCode})
	_, b, err := recv(t, c, 3*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	var m RefusedMessage
	if json.Unmarshal(b, &m); m.Type != TypeRefused || m.Reason != ReasonVersion {
		t.Fatalf("want refused version, got %s", b)
	}
}

// tables.* messages reach the callback, in order, only from a host paired
// at version 5.
func TestTablesMessagesOnlyAtV5(t *testing.T) {
	for _, tc := range []struct {
		max  int
		want int
	}{{0, 0}, {5, 2}} {
		r := newTablesRig(t, true)
		var mu sync.Mutex
		var got []string
		r.link.OnTables(func(typ string, data []byte) {
			mu.Lock()
			got = append(got, typ)
			mu.Unlock()
		})
		c, _, err := dial(t, r.url, "http://localhost:4321")
		if err != nil {
			t.Fatal(err)
		}
		send(t, c, HelloMessage{Type: TypeHello, ProtocolVersion: 4, MaxProtocolVersion: tc.max, Token: testCode})
		if _, _, err := recv(t, c, 3*time.Second); err != nil {
			t.Fatal(err)
		}
		send(t, c, map[string]any{"type": "tables.reset", "generation": 1, "epochMs": 0})
		send(t, c, map[string]any{"type": "tables.catalog", "generation": 1, "tables": []string{}})
		// A cluster message after them proves the reads happened.
		send(t, c, ClusterMessage{Type: TypeCluster, Brokers: []Broker{{ID: "b1", NodeID: 1, Alive: true}}})
		select {
		case <-r.link.Cluster():
		case <-time.After(3 * time.Second):
			t.Fatal("no cluster")
		}
		mu.Lock()
		n := len(got)
		ordered := n < 2 || (got[0] == "tables.reset" && got[1] == "tables.catalog")
		mu.Unlock()
		if n != tc.want || !ordered {
			t.Fatalf("maxProtocolVersion %d: got %v", tc.max, got)
		}
	}
}

// Lightning (protocol v5, additive): "lightning": true only on a version 5
// welcome, and only with Lightning on.
func TestWelcomeLightning(t *testing.T) {
	for _, c := range []struct {
		name        string
		lightning   bool
		max         int
		wantVersion int
		want        bool
	}{
		{"v5 with lightning", true, 5, 5, true},
		{"v5 without lightning", false, 5, 5, false},
		{"v4 host", true, 0, 4, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			l := New(Options{Code: testCode, BridgeVersion: "0.2.0-dev", BasePort: 19092, Tick: time.Hour, Tables: true, Lightning: c.lightning})
			srv := httptest.NewServer(l.Handler())
			t.Cleanup(srv.Close)
			r := &rig{link: l, srv: srv, url: "ws" + strings.TrimPrefix(srv.URL, "http")}
			w := welcomeFor(t, r, HelloMessage{Type: TypeHello, ProtocolVersion: 4, MaxProtocolVersion: c.max, Token: testCode})
			if w.ProtocolVersion != c.wantVersion || w.Lightning != c.want {
				t.Fatalf("got version %d lightning %v", w.ProtocolVersion, w.Lightning)
			}
		})
	}
}
