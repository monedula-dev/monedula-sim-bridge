package brokersrv

import (
	"reflect"
	"slices"
)

// Served API tables (docs/protocol-v5.md, "API tables (additive)"; the
// website's docs/superpowers/specs/2026-12-19-iggy-gateway-bridge-design.md,
// section 3.2). A host whose hello offered "apiTables" may send, in its
// cluster message, the API surface of the system it serves (Apache Iggy's
// Kafka gateway 0.2.0 is the first): it replaces the Kafka 4.4 table for
// every listener, as the firewall (parseHeaderFor), in ApiVersions and in
// the rule for a too high ApiVersions version. The bridge serves only what it
// can relay: a key it does not implement is left out, a range is cut to the
// versions it relays, and each such change is logged once per table change.
//
// Produce may advertise a minimum below the one it accepts (advertisedMin,
// KAFKA-18659: librdkafka needs Produce v0 in ApiVersions). Under a served
// table a request in [advertisedMin, min) is read: with acks=0 it is dropped
// (no response, nothing relayed), any other acks closes the connection, as
// the gateway does (apache/iggy kafka-gateway-0.2.0,
// gateways/kafka/src/protocol/handlers/produce.rs and
// tests/version_firewall_tests.rs). Under the Kafka table such a request
// closes the connection whatever its acks.

// APITable is the API surface a host serves in place of the Kafka 4.4 table
// (the cluster message's apis).
type APITable struct {
	// Name is for logs only ("iggy-kafka-gateway-0.2.0").
	Name string
	// Features: ApiVersions v3+ reports the bridge's features
	// (metadata.version, transaction.version); false reports none.
	Features bool
	// MaxFrameBytes caps a request frame; larger closes the connection.
	// Zero or less keeps the bridge's own cap (100 MiB), which also bounds it.
	MaxFrameBytes int
	Keys          []APIRange
}

// APIRange is one key of a served table: versions Min to Max are accepted;
// with HasAdvertisedMin, ApiVersions reports AdvertisedMin as the minimum
// (Produce only, below Min).
type APIRange struct {
	Key, Min, Max    int16
	HasAdvertisedMin bool
	AdvertisedMin    int16
}

// apiSet is a served table as the bridge serves it: rows sorted by key and
// cut to what it relays.
type apiSet struct {
	name     string
	entries  []TableEntry
	features bool
	maxFrame int32
}

const produceKey int16 = 0

// relayOnly lists the keys the bridge relays that the Kafka 4.4 table does
// not advertise: a served table may list them. OffsetDelete v0 (Kafka 4.4.0
// OffsetDeleteRequest.json "validVersions": "0"; the Iggy gateway serves
// it) stays out of the Kafka table for now (the website's design spec,
// section 4.1 item 2).
var relayOnly = []TableEntry{
	{Key: 47, Min: 0, Max: 0},
}

// capability is what the bridge can serve of a key: Min to Max relayed (or,
// for ApiVersions and the ACL keys, answered by the bridge), and for Produce
// the versions below Min it can read (kmsg decodes Produce v0-v2) to apply
// the rule above.
func capability(key int16) (TableEntry, bool) {
	for _, e := range apiTable {
		if e.Key == key {
			// The relay handles EndTxn and TxnOffsetCommit v5 (transaction
			// version 2), whatever the Kafka table advertises now.
			e.Max = maxFor(e, featureLevels{txnVersion: transactionVersionMax})
			if key == produceKey {
				e.AdvertiseLower, e.AdvertisedMin = true, 0
			}
			return e, true
		}
	}
	for _, e := range relayOnly {
		if e.Key == key {
			return e, true
		}
	}
	return TableEntry{}, false
}

// Capabilities lists every key the bridge can serve, with the versions it
// relays (see capability), Kafka's table first.
func Capabilities() []TableEntry {
	var out []TableEntry
	for _, e := range append(Table(), relayOnly...) {
		c, _ := capability(e.Key)
		out = append(out, c)
	}
	return out
}

// newAPISet builds what the bridge serves of t (nil: the Kafka table), and
// logs every row it leaves out or cuts.
func newAPISet(t *APITable, logf func(format string, args ...any)) *apiSet {
	if t == nil {
		return nil
	}
	note := func(format string, args ...any) {
		logf("API table %q: "+format, append([]any{t.Name}, args...)...)
	}
	set := &apiSet{name: t.Name, features: t.Features, maxFrame: maxFrame}
	switch {
	case t.MaxFrameBytes > maxFrame:
		note("maxFrameBytes %d is above this bridge's %d: capped", t.MaxFrameBytes, maxFrame)
	case t.MaxFrameBytes > 0:
		set.maxFrame = int32(t.MaxFrameBytes)
	}
	keys := slices.Clone(t.Keys)
	slices.SortStableFunc(keys, func(a, b APIRange) int { return int(a.Key) - int(b.Key) })
	for i, k := range keys {
		if i > 0 && keys[i-1].Key == k.Key {
			note("key %d is listed twice: the first row is served", k.Key)
			continue
		}
		c, ok := capability(k.Key)
		if !ok {
			note("key %d is not relayed by this bridge: left out", k.Key)
			continue
		}
		e := TableEntry{Key: k.Key, Min: max(k.Min, c.Min), Max: min(k.Max, c.Max)}
		if e.Min > e.Max {
			note("key %d has no version this bridge relays (%d-%d, this bridge %d-%d): left out", k.Key, k.Min, k.Max, c.Min, c.Max)
			continue
		}
		if e.Min != k.Min {
			note("key %d minimum %d is below this bridge's %d: raised", k.Key, k.Min, c.Min)
		}
		if e.Max != k.Max {
			note("key %d maximum %d is above this bridge's %d: capped", k.Key, k.Max, c.Max)
		}
		if k.HasAdvertisedMin && k.AdvertisedMin < e.Min {
			switch {
			case !c.AdvertiseLower:
				note("key %d advertisedMin %d ignored: only Produce advertises below its minimum", k.Key, k.AdvertisedMin)
			case k.AdvertisedMin < c.advertisedMin():
				note("key %d advertisedMin %d is below this bridge's %d: ignored", k.Key, k.AdvertisedMin, c.advertisedMin())
			default:
				e.AdvertiseLower, e.AdvertisedMin = true, k.AdvertisedMin
			}
		}
		set.entries = append(set.entries, e)
	}
	// Every client starts with ApiVersions, which the bridge answers itself.
	if !slices.ContainsFunc(set.entries, func(e TableEntry) bool { return e.Key == apiVersionsKey }) {
		c, _ := capability(apiVersionsKey)
		note("key %d (ApiVersions) is missing: served at %d-%d", apiVersionsKey, c.Min, c.Max)
		i, _ := slices.BinarySearchFunc(set.entries, apiVersionsKey, func(e TableEntry, k int16) int { return int(e.Key) - int(k) })
		set.entries = slices.Insert(set.entries, i, c)
	}
	return set
}

// equal reports whether two served tables serve the same (the name aside).
func (a *apiSet) equal(b *apiSet) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.features == b.features && a.maxFrame == b.maxFrame && slices.Equal(a.entries, b.entries)
}

// SetAPITable makes the listeners serve t, a host's served table, or the
// Kafka 4.4 table for nil. A change of what is served closes every client
// connection (as a host leaving does: idle ones now, busy ones after their
// in-flight responses), so each client negotiates ApiVersions again; the
// listeners stay. The same table again changes nothing and logs nothing.
func (s *Server) SetAPITable(t *APITable) {
	s.tableMu.Lock()
	defer s.tableMu.Unlock()
	if reflect.DeepEqual(t, s.tableIn) {
		return
	}
	if t != nil {
		c := *t
		c.Keys = slices.Clone(t.Keys)
		s.tableIn = &c
	} else {
		s.tableIn = nil
	}
	set := newAPISet(t, s.logf)
	if set.equal(s.apis.Load()) {
		return
	}
	s.mu.Lock()
	s.apis.Store(set)
	var conns []*conn
	for _, l := range s.listeners {
		for c := range l.conns {
			conns = append(conns, c)
		}
	}
	for l := range s.draining {
		for c := range l.conns {
			conns = append(conns, c)
		}
	}
	s.mu.Unlock()
	if set == nil {
		s.logf("serving the Kafka 4.4 API table; client connections closed to negotiate again")
	} else {
		s.logf("serving the API table %q (%d keys); client connections closed to negotiate again", set.name, len(set.entries))
	}
	for _, c := range conns {
		c.drain()
	}
}
