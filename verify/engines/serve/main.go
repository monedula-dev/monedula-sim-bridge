// Command serve runs the bridge's table listeners on the standard scenario
// (internal/tables/tablestest) and writes the rows each snapshot must
// return, so engines in Docker can be checked against it (check.sh).
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strconv"

	"github.com/monedula-dev/monedula-sim-bridge/v2/internal/tables"
	"github.com/monedula-dev/monedula-sim-bridge/v2/internal/tables/tablestest"
)

func main() {
	catPort := flag.Int("catalog-port", tables.DefaultCatalogPort, "catalog port")
	s3Port := flag.Int("s3-port", tables.DefaultS3Port, "S3 port")
	expected := flag.String("expected", "expected.json", "where to write the expected rows")
	flag.Parse()

	h := tablestest.Standard()
	m := tables.NewMirror(tables.MirrorOptions{Logf: func(f string, a ...any) { fmt.Fprintf(os.Stderr, f+"\n", a...) }})
	for _, msg := range h.Drain() {
		if err := m.Apply(tablestest.Type(msg), msg); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
	}
	// Expected: per table, its identifier, format version, whether it has
	// equality deletes, and per snapshot the rows keyed by column name.
	type snap struct {
		ID   int64            `json:"id"`
		Rows []map[string]any `json:"rows"`
	}
	type tbl struct {
		Namespace []string `json:"namespace"`
		Name      string   `json:"name"`
		Format    int      `json:"format"`
		Current   int64    `json:"current"`
		Snapshots []snap   `json:"snapshots"`
	}
	out := map[string]tbl{}
	for _, name := range h.Live() {
		t := h.Tables[name]
		ns, tn := tables.SplitName(name)
		e := tbl{Namespace: ns, Name: tn, Format: t.FV, Current: t.Current().ID}
		for _, s := range t.Snapshots() {
			sp := snap{ID: s.ID, Rows: []map[string]any{}}
			for _, r := range t.Scan(s) {
				row := map[string]any{}
				for _, f := range t.Fields {
					row[f.Name] = r[f.ID]
				}
				sp.Rows = append(sp.Rows, row)
			}
			e.Snapshots = append(e.Snapshots, sp)
		}
		out[name] = e
	}
	b, _ := json.MarshalIndent(out, "", " ")
	if err := os.WriteFile(*expected, b, 0o644); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	srv := tables.NewServer(tables.ServerOptions{CatalogPort: *catPort, S3Port: *s3Port, Mirror: m})
	if err := srv.Open(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	fmt.Println("serving catalog on 127.0.0.1:" + strconv.Itoa(*catPort) + ", S3 on 127.0.0.1:" + strconv.Itoa(*s3Port))
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, os.Interrupt)
	<-sig
	srv.Close()
}
