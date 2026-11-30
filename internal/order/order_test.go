package order

import (
	"context"
	"sync"
	"testing"
	"time"
)

// Requests released out of order still pass the gate in the order they were
// chained: the second waits for the first even if it is ready first.
func TestChainKeepsOrder(t *testing.T) {
	ctx := context.Background()
	c1, r1 := New(ctx, nil)
	c2, r2 := New(ctx, r1)
	c3, _ := New(ctx, r2)

	var mu sync.Mutex
	var got []int
	var wg sync.WaitGroup
	for i, c := range []context.Context{c3, c2, c1} {
		wg.Add(1)
		go func(n int, c context.Context) {
			defer wg.Done()
			Wait(c)
			mu.Lock()
			got = append(got, n)
			mu.Unlock()
			Release(c)
		}(3-i, c)
		time.Sleep(10 * time.Millisecond)
	}
	wg.Wait()
	if len(got) != 3 || got[0] != 1 || got[1] != 2 || got[2] != 3 {
		t.Fatalf("order %v, want [1 2 3]", got)
	}
}

// A request that releases before the earlier one still waits for it, so the
// one after it cannot overtake the earlier request.
func TestEarlyReleaseWaitsForEarlier(t *testing.T) {
	ctx := context.Background()
	c1, r1 := New(ctx, nil)
	c2, r2 := New(ctx, r1)
	released := make(chan struct{})
	go func() { Release(c2); close(released) }()
	select {
	case <-released:
		t.Fatal("second released before the first")
	case <-r2:
		t.Fatal("second's gate open before the first released")
	case <-time.After(30 * time.Millisecond):
	}
	Release(c1)
	<-released
	select {
	case <-r2:
	case <-time.After(time.Second):
		t.Fatal("second's gate never opened")
	}
	Release(c1) // idempotent
}

// A cancelled context does not wait for the earlier requests.
func TestWaitEndsWithContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	_, r1 := New(ctx, nil)
	c2, _ := New(ctx, r1)
	cancel()
	done := make(chan struct{})
	go func() { Wait(c2); close(done) }()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Wait ignored a cancelled context")
	}
	Wait(context.Background()) // no gate: returns at once
}
