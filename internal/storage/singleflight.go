package storage

import (
	"context"
	"sync"
	"time"
)

const singleflightQueryTimeout = 15 * time.Second

type flightCall struct {
	done    chan struct{}
	waiters int
	val     any
	err     error
}

// flightGroup coalesces concurrent cache-miss database reads for the same key
// so a burst of requests after TTL expiry runs one database query instead of
// stampeding the connection pool.
type flightGroup struct {
	mu    sync.Mutex
	calls map[string]*flightCall
}

func (g *flightGroup) waiters(key string) int {
	g.mu.Lock()
	defer g.mu.Unlock()
	if c, ok := g.calls[key]; ok {
		return c.waiters
	}
	return 0
}

func doFlight[T any](g *flightGroup, ctx context.Context, key string, fn func(context.Context) (T, error)) (T, error) {
	var zero T
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}

	g.mu.Lock()
	if g.calls == nil {
		g.calls = make(map[string]*flightCall)
	}
	if c, ok := g.calls[key]; ok {
		c.waiters++
		g.mu.Unlock()
		select {
		case <-ctx.Done():
			return zero, ctx.Err()
		case <-c.done:
			if c.err != nil {
				return zero, c.err
			}
			v, _ := c.val.(T)
			return v, nil
		}
	}
	c := &flightCall{done: make(chan struct{})}
	g.calls[key] = c
	g.mu.Unlock()

	go func() {
		// Detach from the first caller's request cancellation so one aborted
		// client request cannot fail other concurrent waiters sharing this
		// flight, while still bounding the background query lifetime.
		dbCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), singleflightQueryTimeout)
		defer cancel()
		defer func() {
			g.mu.Lock()
			delete(g.calls, key)
			g.mu.Unlock()
			close(c.done)
		}()
		v, err := fn(dbCtx)
		c.val = v
		c.err = err
	}()

	select {
	case <-ctx.Done():
		return zero, ctx.Err()
	case <-c.done:
		if c.err != nil {
			return zero, c.err
		}
		v, _ := c.val.(T)
		return v, nil
	}
}
