// Package order keeps the requests of one client connection in order on their
// way to the host while the broker server handles them concurrently.
//
// The broker server reads a connection's requests ahead of their answers (a
// client pipelines up to its max.in.flight), so a request waiting for the
// host does not hold up the ones behind it. Kafka answers a connection's
// requests in order, and the host must also see them in order: an idempotent
// producer's batches carry sequence numbers, and a produce sent after another
// must land after it. Each request's context carries a gate chained to the
// previous request's: Wait blocks until every earlier request of the
// connection has sent its first host message or finished, Release opens the
// gate for the next one.
package order

import (
	"context"
	"sync"
)

type gate struct {
	prev <-chan struct{}
	mine chan struct{}
	once sync.Once
}

type key struct{}

// New returns a context for the next request of a connection, chained after
// prev (the channel the previous request's New returned; nil for the first),
// and the channel that closes when this request releases.
func New(ctx context.Context, prev <-chan struct{}) (context.Context, <-chan struct{}) {
	g := &gate{prev: prev, mine: make(chan struct{})}
	return context.WithValue(ctx, key{}, g), g.mine
}

// Wait blocks until every earlier request of the connection has released, or
// ctx ends. A context without a gate returns at once.
func Wait(ctx context.Context) {
	g, ok := ctx.Value(key{}).(*gate)
	if !ok || g.prev == nil {
		return
	}
	select {
	case <-g.prev:
	case <-ctx.Done():
	}
}

// Release lets the next request of the connection go. It first waits for the
// earlier ones, so the order holds even for a request that never talks to the
// host. Safe to call more than once.
func Release(ctx context.Context) {
	g, ok := ctx.Value(key{}).(*gate)
	if !ok {
		return
	}
	Wait(ctx)
	g.once.Do(func() { close(g.mine) })
}
