// Package bridge wires the host link, the relay, the per-broker listeners
// and the table listeners into one runnable bridge. main and the end-to-end
// tests both use it.
package bridge

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/monedula-dev/monedula-sim-bridge/v2/internal/brokersrv"
	"github.com/monedula-dev/monedula-sim-bridge/v2/internal/hostlink"
	"github.com/monedula-dev/monedula-sim-bridge/v2/internal/lightning"
	"github.com/monedula-dev/monedula-sim-bridge/v2/internal/relay"
	"github.com/monedula-dev/monedula-sim-bridge/v2/internal/tables"
)

var (
	_ brokersrv.ConnEvents     = connEvents{}
	_ relay.Requester          = (*hostlink.Link)(nil)
	_ brokersrv.RequestHandler = (*relay.Relay)(nil)
)

// Options configures a Bridge.
type Options struct {
	// WSPort is the WebSocket port on 127.0.0.1; 0 picks a free one.
	WSPort int
	// BasePort is the first client port; broker N listens on BasePort+N-1.
	BasePort int
	// Code is the pairing code.
	Code string
	// Version is the bridge version sent in welcome.
	Version string
	// Tick is the tick interval; zero means 1200 ms.
	Tick time.Duration
	// Log receives listener errors; nil discards them.
	Log io.Writer

	// NoTables keeps the table listeners closed and welcome without
	// "tables" (--no-tables): Kafka only.
	NoTables bool
	// CatalogPort and S3Port are the Iceberg REST catalog's and the S3
	// subset's ports on 127.0.0.1; 0 picks a free one.
	CatalogPort int
	S3Port      int
	// TablesMaxBytes caps the table mirror; 0 means the default (256 MiB),
	// negative no cap.
	TablesMaxBytes int64

	// NoLightning keeps the Lightning query API closed and welcome without
	// "lightning" (--no-lightning); NoTables does too.
	NoLightning bool
	// LightningPort is the Lightning query API's port on 127.0.0.1; 0 picks
	// a free one.
	LightningPort int
	// Lightning tunes the Lightning API's waits (tests); zero values are
	// the defaults. Its Query and Unavailable are set by New.
	Lightning lightning.Options
}

// Bridge is a configured, bound bridge. Call Run once.
type Bridge struct {
	opts Options
	ln   net.Listener
	link *hostlink.Link
	srv  *brokersrv.Server
	// mirror and tables serve the simulator's Iceberg tables (nil with
	// NoTables).
	mirror *tables.Mirror
	tables *tables.Server
	// lightning serves Lightning Tables' query API (nil with NoTables or
	// NoLightning); hostLightning is set once the paired host sent a
	// lightning.tables message (it serves Lightning Tables).
	lightning     *lightning.Server
	hostLightning atomic.Bool

	// applyMu orders cluster applies against the unpair cleanup.
	applyMu sync.Mutex
}

// New binds the WebSocket listener on 127.0.0.1:WSPort and builds the parts.
// No client listener opens until a paired host sends a cluster message.
func New(opts Options) (*Bridge, error) {
	log := opts.Log
	if log == nil {
		log = io.Discard
	}
	ln, err := net.Listen("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(opts.WSPort)))
	if err != nil {
		return nil, err
	}
	link := hostlink.New(hostlink.Options{Code: opts.Code, BridgeVersion: opts.Version, BasePort: opts.BasePort, Tick: opts.Tick, Now: time.Now,
		Tables: !opts.NoTables, Lightning: !opts.NoTables && !opts.NoLightning})
	rl := relay.New(link)
	srv := brokersrv.New(brokersrv.Options{
		BasePort: opts.BasePort,
		Handler:  rl,
		Events:   connEvents{Link: link, relay: rl},
		OnError:  func(err error) { fmt.Fprintf(log, "monedula-sim-bridge: %v\n", err) },
		Logf:     func(format string, args ...any) { fmt.Fprintf(log, "monedula-sim-bridge: "+format+"\n", args...) },
	})
	b := &Bridge{opts: opts, ln: ln, link: link, srv: srv}
	if !opts.NoTables {
		b.mirror = tables.NewMirror(tables.MirrorOptions{MaxBytes: opts.TablesMaxBytes,
			Logf: func(format string, args ...any) { fmt.Fprintf(log, "monedula-sim-bridge: "+format+"\n", args...) }})
		b.tables = tables.NewServer(tables.ServerOptions{CatalogPort: opts.CatalogPort, S3Port: opts.S3Port,
			Mirror: b.mirror, Paired: link.Paired})
		// The tables.* messages, in order, on the host's read loop. The
		// listeners open once a paired host's catalog lists a table.
		link.OnTables(func(typ string, data []byte) {
			if b.mirror.Apply(typ, data) != nil || typ != tables.TypeCatalog || !b.mirror.HasTables() || b.tables.IsOpen() {
				return
			}
			if err := b.tables.Open(); err != nil {
				fmt.Fprintf(log, "monedula-sim-bridge: table listeners: %v\n", err)
			}
		})
	}
	if !opts.NoTables && !opts.NoLightning {
		b.wireLightning(log)
	}
	// The served topics' ids, as each cluster message lists them.
	link.OnTopics(func(ts []hostlink.TopicID) {
		m := make(map[string]string, len(ts))
		for _, t := range ts {
			m[t.Name] = t.TopicID
		}
		rl.SetTopics(m)
	})
	// The host left: close every listener and idle connection now; busy
	// connections write their in-flight fallback answer, then close (R17).
	// The link keeps the pairing slot taken until this returns (R15b).
	link.OnUnpaired(func() {
		b.applyMu.Lock()
		defer b.applyMu.Unlock()
		srv.Drain()
		// The next host starts on the Kafka table until its cluster
		// message says otherwise.
		srv.SetAPITable(nil)
		// The table mirror goes with its host: the catalog answers 503
		// and every key NoSuchKey until a host pairs and pushes again.
		if b.mirror != nil {
			b.mirror.Drop()
		}
		b.hostLightning.Store(false)
	})
	return b, nil
}

// wireLightning builds the Lightning query API: each statement goes to the
// host as a lightning.query request; the listener opens once a paired host
// lists a Lightning Table.
func (b *Bridge) wireLightning(log io.Writer) {
	api := b.opts.Lightning
	hostTimeout := api.HostTimeout
	if hostTimeout <= 0 {
		hostTimeout = lightning.DefaultHostTimeout
	}
	api.Query = func(ctx context.Context, clientID string, q lightning.HostQuery) (json.RawMessage, error) {
		body, err := json.Marshal(q)
		if err != nil {
			return nil, err
		}
		raw, err := b.link.Request(ctx, hostlink.RequestMessage{API: hostlink.APILightningQuery, ClientID: clientID,
			ExpectResponse: true, Body: body}, hostTimeout)
		switch {
		case errors.Is(err, hostlink.ErrNoHost):
			return nil, lightning.ErrNoHost
		case errors.Is(err, hostlink.ErrTimeout):
			return nil, lightning.ErrTimeout
		}
		return raw, err
	}
	api.Unavailable = func() string {
		switch {
		case !b.link.Paired():
			return "No simulator tab is paired with the bridge."
		case !b.hostLightning.Load():
			return "The paired simulator tab serves no Lightning Tables (an older playground, or the feature is off)."
		}
		return ""
	}
	b.lightning = lightning.NewServer(lightning.ServerOptions{Port: b.opts.LightningPort, API: api})
	b.link.OnLightning(func(typ string, data []byte) {
		if typ != hostlink.TypeLightningTables {
			return
		}
		var m struct {
			Tables []string `json:"tables"`
		}
		if json.Unmarshal(data, &m) != nil {
			return
		}
		b.hostLightning.Store(true)
		if len(m.Tables) == 0 || b.lightning.IsOpen() {
			return
		}
		if err := b.lightning.Open(); err != nil {
			fmt.Fprintf(log, "monedula-sim-bridge: Lightning listener: %v\n", err)
		}
	})
}

// LightningAddr is the Lightning query API's address, "" while it is closed
// (or with NoTables or NoLightning).
func (b *Bridge) LightningAddr() string {
	if b.lightning == nil {
		return ""
	}
	return b.lightning.Addr()
}

// connEvents passes connection events to the host link and tells the relay
// when a connection closed, so it drops what it kept for it.
type connEvents struct {
	*hostlink.Link
	relay *relay.Relay
}

func (e connEvents) ConnClose(connID string) {
	e.relay.ConnClosed(connID)
	e.Link.ConnClose(connID)
}

// Addr is the WebSocket listener address (host:port).
func (b *Bridge) Addr() string { return b.ln.Addr().String() }

// CatalogAddr and S3Addr are the table listeners' addresses, "" while they
// are closed (or with NoTables).
func (b *Bridge) CatalogAddr() string {
	if b.tables == nil {
		return ""
	}
	return b.tables.CatalogAddr()
}

func (b *Bridge) S3Addr() string {
	if b.tables == nil {
		return ""
	}
	return b.tables.S3Addr()
}

// Run serves until ctx ends, then closes the host socket, every client
// listener and connection, and the WebSocket listener. It returns nil after a
// clean shutdown and the serve error otherwise.
func (b *Bridge) Run(ctx context.Context) error {
	hs := &http.Server{Handler: b.link.Handler(), ReadHeaderTimeout: 10 * time.Second}
	serveErr := make(chan error, 1)
	go func() { serveErr <- hs.Serve(b.ln) }()

	stop := make(chan struct{})
	applied := make(chan struct{})
	go func() {
		defer close(applied)
		b.applyClusters(stop)
	}()

	var err error
	select {
	case <-ctx.Done():
	case err = <-serveErr:
	}
	hs.Close() // stops accepting upgrades; hijacked host sockets are closed below
	b.link.Close()
	close(stop)
	<-applied
	b.srv.Close()
	if b.tables != nil {
		b.tables.Close()
	}
	if b.lightning != nil {
		b.lightning.Close()
	}
	if errors.Is(err, http.ErrServerClosed) {
		err = nil
	}
	return err
}

// applyClusters feeds the host's cluster messages to the listeners.
func (b *Bridge) applyClusters(stop <-chan struct{}) {
	for {
		select {
		case <-stop:
			return
		case m := <-b.link.Cluster():
			brokers := make([]brokersrv.Broker, len(m.Brokers))
			for i, br := range m.Brokers {
				brokers[i] = brokersrv.Broker{NodeID: br.NodeID, Alive: br.Alive}
			}
			b.applyMu.Lock()
			// A message read just before its host left must not reopen
			// listeners after the unpair cleanup closed them.
			if b.link.Paired() {
				// A change of served table closes the client connections
				// before the listeners follow the brokers.
				b.srv.SetAPITable(apiTable(m.APIs))
				b.srv.SetTransactionVersion(m.TransactionVersion)
				b.srv.Apply(brokers)
			}
			b.applyMu.Unlock()
		}
	}
}

// apiTable converts a cluster message's apis for the listeners (nil: the
// Kafka 4.4 table). An absent "features" reports the bridge's features.
func apiTable(t *hostlink.APITable) *brokersrv.APITable {
	if t == nil {
		return nil
	}
	out := &brokersrv.APITable{Name: t.Name, Features: t.Features == nil || *t.Features, MaxFrameBytes: t.MaxFrameBytes,
		Keys: make([]brokersrv.APIRange, 0, len(t.Keys))}
	for _, k := range t.Keys {
		r := brokersrv.APIRange{Key: k.Key, Min: k.Min, Max: k.Max}
		if k.AdvertisedMin != nil {
			r.HasAdvertisedMin, r.AdvertisedMin = true, *k.AdvertisedMin
		}
		out.Keys = append(out.Keys, r)
	}
	return out
}

// SlotFree reports whether a new host can pair now. After a host leaves, the
// client listeners close inside the unpair cleanup and the pairing slot is
// freed only once that cleanup returns (R15b), so a host that pairs as soon
// as the listeners refuse can still be closed with 1008 "busy".
func (b *Bridge) SlotFree() bool { return b.link.SlotFree() }
