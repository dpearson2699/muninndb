package replication

import (
	"bytes"
	"context"
	"errors"
	"iter"
	"sync"
	"testing"
	"time"

	"github.com/cockroachdb/pebble"
)

func TestLostHandoffReply(t *testing.T) {
	net := cluster(t, Member{"b", Lobe}, Member{"s", Sentinel})
	net.start(t)
	c, b := net.nodes["c"], net.nodes["b"]
	p := write(t, c, "last")
	net.drop = Transfer
	net.intercept = func(from, to string, q Request, _ *Reply) {
		if q.Op == Confirm {
			if _, err := c.Admit(); !errors.Is(err, ErrFenced) {
				t.Fatal("admission open during handoff")
			}
		}
	}
	h, err := c.Handoff(t.Context(), "transfer", "b")
	want(t, err, ErrHandoffOutcomeUnknown)
	if h.Final != p || h.Term != 2 || h.ID != "transfer" {
		t.Fatal(h)
	}
	if p := write(t, b, "new term"); p.Seq != 2 {
		t.Fatal(p)
	}
	_, err = c.Admit()
	want(t, err, ErrFenced)
	net.restart(t, "c")
	c = net.nodes["c"]
	want(t, c.Promote(t.Context(), 3), ErrFenced)
	want(t, c.ResolveHandoff(t.Context(), h.ID, h.Term+1), ErrHandoffOutcomeUnknown)
	must(t, c.ResolveHandoff(t.Context(), h.ID, h.Term))
	_, err = c.Admit()
	want(t, err, ErrFenced)
	s, err := net.disks["c"].Load()
	must(t, err)
	if s.Pending.ID != "" || s.Completed != h {
		t.Fatal(s)
	}
}

func TestHandoffDrainsAcceptedBatches(t *testing.T) {
	net := cluster(t)
	net.start(t)
	c := net.nodes["c"]
	const count = 200
	accepted := make([]*Admission, count)
	for i := range accepted {
		a, err := c.Admit()
		must(t, err)
		accepted[i] = a
	}
	results := make(chan error, count)
	var group sync.WaitGroup
	for _, a := range accepted {
		group.Go(func() { _, err := a.Commit(t.Context(), []byte("work")); results <- err })
	}
	h, err := c.Handoff(t.Context(), "drain", "a")
	group.Wait()
	must(t, err)
	for range count {
		must(t, <-results)
	}
	if h.Final.Seq != count {
		t.Fatal(h)
	}
	s, _ := net.nodes["a"].Status()
	if s.Head != h.Final || s.Completed != h {
		t.Fatal(s)
	}
}

func TestHandoffDrainTimeout(t *testing.T) {
	net := cluster(t)
	net.start(t)
	c := net.nodes["c"]
	a, err := c.Admit()
	must(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = c.Handoff(ctx, "timeout", "a")
	want(t, err, ErrHandoffOutcomeUnknown)
	_, err = a.Commit(t.Context(), nil)
	want(t, err, ErrFenced)
	_, err = c.Admit()
	want(t, err, ErrFenced)
}

func TestContinuityAndRediscovery(t *testing.T) {
	net := cluster(t)
	net.start(t)
	c, a := net.nodes["c"], net.nodes["a"]
	key, _ := a.sessions.Load("c")
	apply := func(e Entry) error { _, err := a.Apply(t.Context(), "c", key.(Digest), 1, e); return err }
	first := write(t, c, "first")
	second := write(t, c, "second")
	one, err := net.disks["c"].Entry(1)
	must(t, err)
	two, err := net.disks["c"].Entry(2)
	must(t, err)
	_, err = a.Apply(t.Context(), "c", key.(Digest), 2, one)
	want(t, err, ErrAuthentication)
	bad := one
	bad.CRC32C++
	want(t, apply(bad), ErrCorrupt)
	bad = one
	bad.Digest[0]++
	want(t, apply(bad), ErrCorrupt)
	want(t, apply(two), ErrGap)
	if s, status := a.Status(); s.Head.Seq != 0 || status != 503 {
		t.Fatal(s, status)
	}
	must(t, a.CatchUp(t.Context(), "c"))
	must(t, apply(one))
	if s, status := a.Status(); s.Head != second || status != 200 {
		t.Fatal(s, status)
	}
	if first.Digest != two.PrevDigest {
		t.Fatal("chain")
	}
	net.advance(5 * time.Second)
	must(t, c.Renew(t.Context()))
	net.advance(5 * time.Second)
	want(t, apply(two), ErrRediscover)
	connect(t, a, c)
	want(t, apply(one), ErrAuthentication)
	must(t, a.CatchUp(t.Context(), "c"))
	key, _ = a.sessions.Load("c")
	other := cluster(t)
	other.start(t)
	write(t, other.nodes["c"], "diverged")
	conflict, err := other.disks["c"].Entry(1)
	must(t, err)
	want(t, apply(conflict), ErrHalted)
	if s, status := a.Status(); !s.Halted || status != 503 {
		t.Fatal(s, status)
	}
}

func TestSoftPruneByAgeAndBytes(t *testing.T) {
	for _, age := range []time.Duration{0, MaxAge} {
		net := cluster(t)
		net.start(t)
		c, a := net.nodes["c"], net.nodes["a"]
		d := net.disks["c"]
		d.age = age
		for i := range 33 {
			write(t, c, "record")
			d.sizes[uint64(i+1)] = MaxFrame
		}
		must(t, c.Prune(t.Context()))
		if d.retention.Floor.Seq != 0 {
			t.Fatal("crossed durable ACK")
		}
		must(t, a.CatchUp(t.Context(), "c"))
		must(t, c.Prune(t.Context()))
		expected := uint64(1)
		if age != 0 {
			expected = 33
		}
		if d.retention.Floor.Seq != expected {
			t.Fatal(d.retention)
		}
		_, err := d.read(ProofKey(expected))
		must(t, err)
		_, err = d.Entry(expected)
		want(t, err, pebble.ErrNotFound)
	}
}

type brokenSnapshot struct{ Snapshot }

func (s brokenSnapshot) Chunks(ctx context.Context) iter.Seq2[Chunk, error] {
	return func(yield func(Chunk, error) bool) {
		for c, err := range s.Snapshot.Chunks(ctx) {
			c.CRC32C++
			if !yield(c, err) {
				return
			}
		}
	}
}

func TestPrunedGapSnapshotAndSuffix(t *testing.T) {
	net := cluster(t)
	net.start(t)
	c := net.nodes["c"]
	d, replica := net.disks["c"], net.disks["a"]
	prefix := write(t, c, "prefix")
	must(t, net.nodes["a"].CatchUp(t.Context(), "c"))
	before, err := replica.Load()
	must(t, err)
	before.Halted = true
	must(t, replica.SyncState(before))
	net.restart(t, "a")
	a := net.nodes["a"]
	for i := range 66 {
		write(t, c, "at root")
		d.sizes[uint64(i+1)] = MaxFrame
	}
	d.sizes[67] = MaxFrame
	for _, k := range []byte{0x46, 0x47, 0x48, 0x4a, 0x4b, 0x51, 0x52, 0x53} {
		must(t, d.db.Set([]byte{k}, []byte("copy"), pebble.Sync))
	}
	must(t, c.Prune(t.Context()))
	if d.retention.Floor.Seq != 3 {
		t.Fatal(d.retention)
	}
	for _, i := range []uint64{1, 3} {
		_, err := d.read(ProofKey(i))
		must(t, err)
	}
	peers, err := c.Peers()
	must(t, err)
	if len(peers) != 1 || !peers[0].SnapshotRequired || peers[0].Lag != 66 || peers[0].Durable != prefix {
		t.Fatal(peers)
	}
	net.intercept = func(_, _ string, _ Request, r *Reply) {
		if r.Snapshot != nil {
			r.Snapshot = brokenSnapshot{r.Snapshot}
		}
	}
	want(t, a.CatchUp(t.Context(), "c"), ErrCorrupt)
	s, status := a.Status()
	if status != 503 || !s.InstallingSnapshot || !s.Halted || s.Head != prefix || replica.installed != 0 {
		t.Fatal(s)
	}
	net.intercept = nil
	var suffix Position
	replica.onStage = func() {
		if _, status := a.Status(); status != 503 {
			t.Fatal("healthy during staging")
		}
		suffix = write(t, c, "after pin")
	}
	net.intercept = func(from, to string, q Request, r *Reply) {
		if q.Op == Fetch && q.Position.Seq == 67 {
			s, err := replica.Load()
			must(t, err)
			if !s.Halted || s.Term != before.Term || s.VotedFor != before.VotedFor || !s.Repairing {
				t.Fatal(s)
			}
			b, err := replica.read(value)
			must(t, err)
			if string(b) != "at root" {
				t.Fatal(string(b))
			}
		}
	}
	must(t, a.CatchUp(t.Context(), "c"))
	s, status = a.Status()
	if s.Head != suffix || s.Head.Seq != 68 || s.Halted || status != 200 || replica.installed != 1 || d.pinned != 3 {
		t.Fatal(s, status)
	}
	for _, k := range []byte{0x46, 0x47, 0x4a, 0x4b, 0x53} {
		_, err = replica.read([]byte{k})
		want(t, err, pebble.ErrNotFound)
	}
	for _, k := range []byte{0x48, 0x51, 0x52} {
		b, err := replica.read([]byte{k})
		must(t, err)
		if !bytes.Equal(b, []byte("copy")) {
			t.Fatal(b)
		}
	}
}

func TestUpgradeBarrierComparesReplicatedDataAtEqualPositions(t *testing.T) {
	net := cluster(t, Member{"o", Observer})
	observer := net.disks["o"]
	must(t, observer.db.Set([]byte{0x48, 1}, []byte("different"), pebble.Sync))
	want(t, net.nodes["c"].Promote(t.Context(), 1), ErrBarrier)
	must(t, observer.db.Delete([]byte{0x48, 1}, pebble.Sync))
	must(t, observer.db.Set([]byte{0x53, 1}, []byte("local"), pebble.Sync))
	net.start(t)
}

func TestSnapshotRequiresExplicitPrefixAndLiveAuthority(t *testing.T) {
	net := cluster(t)
	net.start(t)
	c, a := net.nodes["c"], net.nodes["a"]
	d := net.disks["c"]
	for i := range 65 {
		write(t, c, "entry")
		d.sizes[uint64(i+1)] = MaxFrame
	}
	must(t, c.Prune(t.Context()))
	net.intercept = func(_, _ string, q Request, r *Reply) {
		if q.Op == Fetch {
			r.ProvenPrefix = nil
		}
	}
	want(t, a.CatchUp(t.Context(), "c"), ErrPosition)
	net.intercept = nil
	net.disks["a"].onStage = func() { net.advance(grant) }
	want(t, a.CatchUp(t.Context(), "c"), ErrPosition)
	s, status := a.Status()
	if s.Head != (Position{}) || status != 503 || net.disks["a"].installed != 0 {
		t.Fatal(s, status)
	}
}
