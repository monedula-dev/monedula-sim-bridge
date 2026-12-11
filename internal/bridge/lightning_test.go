package bridge

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/monedula-dev/monedula-sim-bridge/v2/internal/fakehost"
)

func postQuery(t *testing.T, addr, body string) (int, string) {
	t.Helper()
	req, err := http.NewRequest("POST", "http://"+addr+"/query/v1", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Basic c2ltOnNpbQ==")
	req.Header.Set("User-Agent", "lightning-test/1")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

const lightningBody = `{"catalog_name":"env-sim","database_name":"lkc-sim","query":"SELECT key FROM orders LIMIT 1"}`

// A host paired at version 5 is told the bridge serves Lightning; the
// listener opens with the first lightning.tables that lists a table; a
// statement is relayed to the host as lightning.query and answered in
// Confluent's envelope; when the host leaves, a statement answers 503.
func TestLightningServedWhilePaired(t *testing.T) {
	b := runBridge(t, Options{LightningPort: freePort(t)})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	h, err := fakehost.DialTables(ctx, b.Addr(), code)
	if err != nil {
		t.Fatal(err)
	}
	if !h.Lightning() {
		t.Fatal("welcome without lightning")
	}
	gotCh := make(chan string, 4)
	h.AnswerLightning(func(body json.RawMessage) any {
		gotCh <- string(body)
		return map[string]any{"table": "orders", "columns": []any{map[string]any{"name": "key", "type": "VARCHAR", "nullable": true}}, "rows": []any{[]any{"k1"}}}
	})
	if err := h.SendLightningTables(ctx); err != nil {
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond)
	if b.LightningAddr() != "" {
		t.Fatal("the Lightning listener opened for an empty list")
	}
	if err := h.SendLightningTables(ctx, "orders"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the Lightning listener", func() bool { return b.LightningAddr() != "" })
	addr := b.LightningAddr()
	status, body := postQuery(t, addr, lightningBody)
	want := `{"api_version":"query/v1","kind":"Statement","result":{"result_format":"JSON","schema":{"columns":[{"name":"key","type":{"type":"VARCHAR","nullable":true,"length":2147483647}}]},"data":[["k1"]]}}`
	if status != 200 || body != want {
		t.Fatalf("%d %s", status, body)
	}
	if got := <-gotCh; got != `{"catalog":"env-sim","database":"lkc-sim","query":"SELECT key FROM orders LIMIT 1"}` {
		t.Fatalf("the host got %s", got)
	}
	if h.Seen("lightning.query") != 1 {
		t.Fatalf("lightning.query seen %d times", h.Seen("lightning.query"))
	}

	h.Close()
	waitFor(t, "503 after the host left", func() bool {
		status, body := postQuery(t, addr, lightningBody)
		return status == 503 && strings.Contains(body, "No simulator tab is paired")
	})
}

// A host that never sends lightning.tables (an older playground) gets no
// statement: the listener, left open by an earlier host, answers 503.
func TestLightningHostWithoutLightning(t *testing.T) {
	b := runBridge(t, Options{LightningPort: freePort(t)})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	h1, err := fakehost.DialTables(ctx, b.Addr(), code)
	if err != nil {
		t.Fatal(err)
	}
	h1.SendLightningTables(ctx, "orders")
	waitFor(t, "the Lightning listener", func() bool { return b.LightningAddr() != "" })
	h1.Close()
	var h2 *fakehost.Host
	waitFor(t, "a second host to pair", func() bool {
		h2, err = fakehost.DialTables(ctx, b.Addr(), code)
		return err == nil
	})
	defer h2.Close()
	status, body := postQuery(t, b.LightningAddr(), lightningBody)
	if status != 503 || !strings.Contains(body, "serves no Lightning Tables") {
		t.Fatalf("%d %s", status, body)
	}
	if h2.Seen("lightning.query") != 0 {
		t.Fatal("a statement reached a host that serves no Lightning Tables")
	}
}

// --no-lightning, --no-tables, and a version 4 host: the welcome has no
// lightning and the listener never opens.
func TestNoLightning(t *testing.T) {
	for _, c := range []struct {
		name string
		opts Options
		dial func(context.Context, string, string) (*fakehost.Host, error)
	}{
		{"no-lightning", Options{NoLightning: true}, fakehost.DialTables},
		{"no-tables", Options{NoTables: true}, fakehost.DialTables},
		{"version 4 host", Options{}, fakehost.Dial},
	} {
		t.Run(c.name, func(t *testing.T) {
			c.opts.LightningPort = freePort(t)
			b := runBridge(t, c.opts)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			h, err := c.dial(ctx, b.Addr(), code)
			if err != nil {
				t.Fatal(err)
			}
			defer h.Close()
			if h.Lightning() {
				t.Fatal("welcome says lightning")
			}
			h.SendLightningTables(ctx, "orders")
			time.Sleep(200 * time.Millisecond)
			if b.LightningAddr() != "" {
				t.Fatal("the Lightning listener opened")
			}
		})
	}
}
