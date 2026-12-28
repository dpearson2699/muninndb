package main

import (
	"context"
	"fmt"
	"net"
	"strings"
	"sync"
	"time"
)

const (
	defaultListenerBindRetries = 3
	defaultListenerBindDelay   = 200 * time.Millisecond
)

type listenerSpec struct {
	name string
	addr string
}

type boundListeners struct {
	mu        sync.Mutex
	listeners map[string]net.Listener
}

func (b *boundListeners) Take(name string) net.Listener {
	if b == nil {
		return nil
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	ln, ok := b.listeners[name]
	if !ok {
		return nil
	}
	delete(b.listeners, name)
	return ln
}

func (b *boundListeners) Addr(name string) string {
	if b == nil {
		return ""
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	ln, ok := b.listeners[name]
	if !ok || ln == nil {
		return ""
	}
	return ln.Addr().String()
}

func (b *boundListeners) CloseAll() {
	if b == nil {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	for name, ln := range b.listeners {
		if ln != nil {
			_ = ln.Close()
		}
		delete(b.listeners, name)
	}
}

func isAddrInUse(err error) bool {
	if err == nil {
		return false
	}
	if isAddrInUseErrno(err) {
		return true
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "address already in use") || strings.Contains(msg, "only one usage of each socket address")
}

func listenWithRetry(ctx context.Context, listenFn func(network, addr string) (net.Listener, error), addr string, retries int, delay time.Duration) (net.Listener, error) {
	if listenFn == nil {
		listenFn = net.Listen
	}
	if retries < 0 {
		retries = 0
	}
	var lastErr error
	for attempt := 0; attempt <= retries; attempt++ {
		ln, err := listenFn("tcp", addr)
		if err == nil {
			return ln, nil
		}
		lastErr = err
		if !isAddrInUse(err) || attempt == retries {
			return nil, lastErr
		}
		if delay > 0 {
			timer := time.NewTimer(delay)
			select {
			case <-ctx.Done():
				timer.Stop()
				return nil, ctx.Err()
			case <-timer.C:
			}
		}
	}
	return nil, lastErr
}

func preBindListeners(ctx context.Context, specs []listenerSpec, retries int, delay time.Duration, listenFn func(network, addr string) (net.Listener, error)) (*boundListeners, error) {
	bound := &boundListeners{listeners: make(map[string]net.Listener, len(specs))}
	for _, spec := range specs {
		if strings.TrimSpace(spec.addr) == "" {
			continue
		}
		ln, err := listenWithRetry(ctx, listenFn, spec.addr, retries, delay)
		if err != nil {
			bound.CloseAll()
			return nil, fmt.Errorf("bind %s on %s: %w", spec.name, spec.addr, err)
		}
		bound.listeners[spec.name] = ln
	}
	return bound, nil
}
