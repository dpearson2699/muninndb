package clusterwire

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/scrypster/muninndb/internal/v2/replication"
)

type monotonicClock struct{ start time.Time }

func (c monotonicClock) Mono() time.Duration { return time.Since(c.start) }
func (monotonicClock) Wait(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func TestHandoffOutlivesRPCTimeout(t *testing.T) {
	c := newClusterWithClock(t, monotonicClock{time.Now()}, 400*time.Millisecond, 200*time.Millisecond)
	c.start(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	h, err := c.peers["c"].Node.Handoff(ctx, "drain", "a")
	must(t, err)
	if state, status := c.peers["a"].Node.Status(); status != 200 || state.Completed != h {
		t.Fatal(status, state.Completed)
	}
}

func TestRenewWithSilentVoter(t *testing.T) {
	for _, timeout := range []time.Duration{100 * time.Millisecond, 600 * time.Millisecond} {
		t.Run(timeout.String(), func(t *testing.T) {
			c := newClusterWithClock(t, monotonicClock{time.Now()}, 300*time.Millisecond, timeout)
			c.start(t)
			received := make(chan struct{})
			silent := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				close(received)
				io.Copy(io.Discard, r.Body)
				<-r.Context().Done()
			}))
			defer silent.Close()
			leader := c.peers["c"]
			leader.peers["s"] = silent.URL
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			must(t, leader.Node.Renew(ctx))
			select {
			case <-received:
			case <-ctx.Done():
				t.Fatal("silent voter never received grant")
			}
		})
	}
}

func pruneLeader(t *testing.T, c *cluster, payload string) replication.Position {
	t.Helper()
	leader := c.peers["c"].Node
	var head replication.Position
	for range 66 {
		head = write(t, leader, payload)
	}
	must(t, leader.Prune(t.Context()))
	return head
}

func TestSnapshotProgress(t *testing.T) {
	c := newClusterWithClock(t, monotonicClock{time.Now()}, grant, 150*time.Millisecond)
	c.start(t)
	head := pruneLeader(t, c, strings.Repeat("p", 32<<10))
	d := c.disks["a"]
	d.onPut = func() { time.Sleep(4 * time.Millisecond) }
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	must(t, c.peers["a"].Node.CatchUp(ctx, "c"))
	if len(d.installed) != 1 || d.installed[0].Head != head {
		t.Fatal("snapshot did not install at the pruned leader's head")
	}
}

func TestStalledSnapshot(t *testing.T) {
	c := newClusterWithClock(t, monotonicClock{time.Now()}, grant, 200*time.Millisecond)
	c.start(t)
	a := c.peers["a"]
	key := a.sessions["c"].key
	peer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tag, err := hex.DecodeString(r.Header.Get("X-Cluster-MAC"))
		if err != nil || len(tag) != len(key) {
			t.Error("missing request tag")
			return
		}
		frames := chain{key: key, tag: replication.Digest(tag)}
		header, err := json.Marshal(response{Status: 200, Manifest: &replication.Manifest{Count: 1}})
		if err != nil || frames.write(w, header) != nil {
			t.Error("could not send snapshot manifest")
			return
		}
		w.(http.Flusher).Flush()
		io.Copy(io.Discard, r.Body)
		<-r.Context().Done()
	}))
	defer peer.Close()
	a.peers["c"] = peer.URL
	for _, mode := range []string{"request", "chunks", "progress"} {
		t.Run(mode, func(t *testing.T) {
			timeout := 2 * time.Second
			if mode == "request" {
				timeout = 100 * time.Millisecond
			}
			ctx, cancel := context.WithTimeout(t.Context(), timeout)
			defer cancel()
			reply, err := a.Call(ctx, "c", key, replication.Request{Op: replication.Fetch})
			must(t, err)
			defer reply.Snapshot.Close()
			if mode == "chunks" {
				var stop context.CancelFunc
				ctx, stop = context.WithTimeout(ctx, 50*time.Millisecond)
				defer stop()
			}
			for _, err := range reply.Snapshot.Chunks(ctx) {
				if mode != "progress" {
					want(t, err, context.DeadlineExceeded)
				} else if ctx.Err() != nil || !errors.Is(err, replication.ErrUnavailable) {
					t.Fatalf("expected progress timeout before caller deadline, got %v", err)
				}
				return
			}
			t.Fatal("missing stream error")
		})
	}
}

func TestShutdownClosesBlockedWriter(t *testing.T) {
	done := make(chan struct{})
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer close(done)
		chunk := make([]byte, 64<<10)
		for {
			if _, err := w.Write(chunk); err != nil {
				return
			}
		}
	}))
	lifetime, stop := context.WithCancel(t.Context())
	server.Config.BaseContext = func(net.Listener) context.Context { return lifetime }
	server.Start()
	defer server.Close()
	tr := &Transport{server: server.Config, client: server.Client(), stop: stop}
	res, err := tr.client.Get(server.URL)
	must(t, err)
	defer res.Body.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	shutdown := make(chan error, 1)
	go func() { shutdown <- tr.Shutdown(ctx) }()
	select {
	case err := <-shutdown:
		want(t, err, context.DeadlineExceeded)
	case <-time.After(time.Second):
		res.Body.Close()
		t.Fatalf("shutdown exceeded deadline: %v", <-shutdown)
	}
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("handler still blocked writing after shutdown")
	}
	conn, err := net.DialTimeout("tcp", server.Listener.Addr().String(), time.Second)
	if err == nil {
		conn.Close()
		t.Fatal("listener still accepting connections")
	}
}
