package bridge

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/monedula-dev/monedula-sim-bridge/v2/internal/fakehost"
	"github.com/monedula-dev/monedula-sim-bridge/v2/internal/tables/tablestest"
)

func runBridge(t *testing.T, opts Options) *Bridge {
	t.Helper()
	opts.Code, opts.Version, opts.Tick = code, "test", 50*time.Millisecond
	opts.BasePort = freePort(t)
	b, err := New(opts)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- b.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Error("Run did not return")
		}
	})
	return b
}

func get(t *testing.T, url string) (int, string) {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

// A host offering version 5 pushes the tables; the listeners open with the
// first catalog that lists a table and serve it; when the host leaves the
// catalog answers 503 and the files are gone.
func TestTablesServedWhilePaired(t *testing.T) {
	b := runBridge(t, Options{})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	h, err := fakehost.DialTables(ctx, b.Addr(), code)
	if err != nil {
		t.Fatal(err)
	}
	if !h.Tables() {
		t.Fatal("welcome without tables")
	}
	if b.CatalogAddr() != "" {
		t.Fatal("table listeners open before any catalog")
	}
	model := tablestest.Standard()
	for _, msg := range model.Drain() {
		if err := h.SendRaw(ctx, msg); err != nil {
			t.Fatal(err)
		}
	}
	waitFor(t, "the table listeners", func() bool { return b.CatalogAddr() != "" })
	var body string
	waitFor(t, "the last table", func() bool {
		code, b := get(t, "http://"+b.CatalogAddr()+"/v1/namespaces/aiven/tables/clicks")
		body = b
		return code == 200
	})
	loc := body[strings.Index(body, `"metadata-location":"`)+len(`"metadata-location":"`):]
	loc = loc[:strings.Index(loc, `"`)]
	fileURL := "http://" + b.S3Addr() + "/" + strings.TrimPrefix(loc, "s3://")
	if code, _ := get(t, fileURL); code != 200 {
		t.Fatalf("metadata file: %d", code)
	}

	h.Close()
	waitFor(t, "503 after the host left", func() bool {
		code, _ := get(t, "http://"+b.CatalogAddr()+"/v1/config")
		return code == 503
	})
	if code, _ := get(t, fileURL); code != 404 {
		t.Fatalf("metadata file after the host left: %d", code)
	}
}

// --no-tables: welcome stays at version 4 without tables, and the listeners
// never open, whatever the host sends.
func TestNoTablesKeepsListenersClosed(t *testing.T) {
	b := runBridge(t, Options{NoTables: true})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	h, err := fakehost.DialTables(ctx, b.Addr(), code)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	if h.Tables() {
		t.Fatal("welcome offers tables with NoTables")
	}
	for _, msg := range tablestest.Standard().Drain() {
		h.SendRaw(ctx, msg)
	}
	time.Sleep(200 * time.Millisecond)
	if b.CatalogAddr() != "" {
		t.Fatal("table listeners opened with NoTables")
	}
}
