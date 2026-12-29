package replication

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestPartitionAndLongestProvenPrefix(t *testing.T) {
	ctx := t.Context()
	net := cluster(t, Member{"b", Lobe}, Member{"s1", Sentinel}, Member{"s2", Sentinel})
	net.start(t)
	a, b, c := net.nodes["a"], net.nodes["b"], net.nodes["c"]
	for range 100 {
		write(t, c, "initial")
	}
	must(t, a.CatchUp(ctx, "c"))
	must(t, b.CatchUp(ctx, "c"))
	p := write(t, c, "tail")
	must(t, a.CatchUp(ctx, "c"))
	net.isolated["a"] = true
	net.isolated["c"] = true
	want(t, c.Renew(ctx), ErrQuorum)
	net.advance(grant)
	want(t, b.Promote(ctx, 2), ErrPosition)
	for _, id := range []string{"b", "s1", "s2"} {
		s, err := net.disks[id].Load()
		must(t, err)
		if s.Term != 2 || s.VotedFor != "b" {
			t.Fatal("missing durable grant", id, s)
		}
	}
	if _, err := b.Admit(); !errors.Is(err, ErrFenced) {
		t.Fatal(err)
	}
	delete(net.isolated, "a")
	net.advance(grant)
	want(t, b.Promote(ctx, 3), ErrPosition)
	net.advance(grant)
	must(t, a.Promote(ctx, 4))
	s, _ := a.Status()
	if !s.UnknownLoss || s.Head != p || p.Seq != 101 {
		t.Fatal(s)
	}
	if next := write(t, a, "next"); next.Seq != 102 {
		t.Fatal(next)
	}
	must(t, b.CatchUp(ctx, "a"))
	delete(net.isolated, "c")
	must(t, c.CatchUp(ctx, "a"))
	for _, n := range []*Node{b, c} {
		s, status := n.Status()
		if s.Head.Seq != 102 || status != 200 {
			t.Fatal(s, status)
		}
	}
}

func TestDeposedAuthoredHeadMustBeProven(t *testing.T) {
	for _, conflict := range []bool{false, true} {
		t.Run(map[bool]string{false: "ahead", true: "divergent"}[conflict], func(t *testing.T) {
			net := cluster(t, Member{"s", Sentinel})
			net.start(t)
			a, c := net.nodes["a"], net.nodes["c"]
			for range 100 {
				write(t, c, "base")
			}
			must(t, a.CatchUp(t.Context(), "c"))
			tail := write(t, c, "revocation")
			net.isolated["c"] = true
			net.advance(grant)
			must(t, a.Promote(t.Context(), 2))
			if conflict {
				write(t, a, "other")
				write(t, a, "newer")
			}
			delete(net.isolated, "c")
			stored, err := net.disks["c"].Load()
			must(t, err)
			stored.Applied = Position{}
			must(t, net.disks["c"].SyncState(stored))
			net.restart(t, "c")
			want(t, net.nodes["c"].CatchUp(t.Context(), "a"), ErrHalted)
			net.restart(t, "c")
			s, status := net.nodes["c"].Status()
			if !s.Halted || status != 503 || s.Head != tail || tail.Seq != 101 || net.disks["c"].installed != 0 {
				t.Fatal(s, status)
			}
			_, err = net.disks["c"].read([]byte{0x49, 4})
			must(t, err)
		})
	}
}

func TestRoleAndCandidateGuards(t *testing.T) {
	net := cluster(t, Member{"s", Sentinel}, Member{"o", Observer})
	for _, id := range []string{"s", "o"} {
		want(t, net.nodes[id].Promote(t.Context(), 1), ErrFenced)
	}
	net.isolated["o"] = true
	want(t, net.nodes["c"].Promote(t.Context(), 1), ErrBarrier)
	delete(net.isolated, "o")
	net.start(t)
	observer, _ := net.nodes["o"].Status()
	if observer.VotedFor != "" {
		t.Fatal(observer)
	}
	want(t, net.nodes["s"].CatchUp(t.Context(), "c"), ErrFenced)
	cfg := net.configs["a"]
	cfg.Members = append(cfg.Members, Member{"s", Sentinel})
	d := net.disks["a"]
	if _, err := New(cfg, net.clocks["a"], d, d, d, route{net, "a"}); err == nil {
		t.Fatal("duplicate voter")
	}
	base, err := d.Load()
	must(t, err)
	for _, change := range []func(*State){
		func(s *State) { s.Halted = true }, func(s *State) { s.InstallingSnapshot = true }, func(s *State) { s.Incomplete = true }, func(s *State) { s.Head = Position{9, Digest{7}} },
	} {
		s := base
		change(&s)
		must(t, d.SyncState(s))
		net.restart(t, "a")
		net.advance(grant)
		want(t, net.nodes["a"].Promote(t.Context(), 2), ErrFenced)
	}
}

func TestLeaseFromSendDriftRestartAndSuspend(t *testing.T) {
	net := cluster(t, Member{"s", Sentinel})

	net.intercept = func(_, to string, q Request, r *Reply) {
		if q.Op == Grant && to == "a" {
			net.advance(time.Second)
		}
	}
	net.start(t)
	net.intercept = nil
	a, c := net.nodes["a"], net.nodes["c"]
	auth, err := c.Authority()
	must(t, err)
	if auth.LeaseUntilMono != 9801980198*time.Nanosecond {
		t.Fatal(auth)
	}
	net.restart(t, "s")
	net.clocks["c"].advance(8801980197 * time.Nanosecond)
	_, err = c.Authority()
	must(t, err)
	net.clocks["a"].advance(9 * time.Second)
	net.clocks["s"].advance(grant - time.Nanosecond)
	net.isolated["c"] = true
	want(t, a.Promote(t.Context(), 2), ErrQuorum)
	net.clocks["c"].advance(time.Hour)
	_, err = c.Authority()
	want(t, err, ErrFenced)
	net.advance(grant)
	must(t, a.Promote(t.Context(), 3))
}

func TestFailedSyncAndUncertainPublication(t *testing.T) {
	net := cluster(t)
	net.disks["a"].failVote = true
	want(t, net.nodes["c"].Promote(t.Context(), 1), ErrQuorum)
	s, err := net.disks["a"].Load()
	must(t, err)
	if s.Term != 0 || s.VotedFor != "" {
		t.Fatal(s)
	}
	for _, after := range []bool{false, true} {
		net := cluster(t)
		net.start(t)
		c := net.nodes["c"]
		d := net.disks["c"]
		clock := net.clocks["c"]
		d.prepare = func() {
			if after {
				clock.afterRead = func() { clock.advance(time.Hour); clock.afterRead = nil }
			} else {
				clock.advance(time.Hour)
			}
		}
		a, err := c.Admit()
		must(t, err)
		_, err = a.Commit(t.Context(), []byte("unsafe"))
		if after {
			want(t, err, ErrUncertain)
		} else {
			want(t, err, ErrFenced)
		}
		s, err := d.Load()
		must(t, err)
		if s.Halted != after || (s.Head.Seq == 1) != after || d.published.Seq != 0 {
			t.Fatal(s)
		}
		_, err = c.Admit()
		want(t, err, ErrFenced)
	}
}

func TestExternalFencingMode(t *testing.T) {
	net := cluster(t)
	clear(net.nodes)
	for _, id := range []string{"c", "a"} {
		cfg := net.configs[id]
		cfg.AutoTakeoverDisabled = true
		cfg.VerifyExternalFence = func(_ context.Context, id string, term uint64) error {
			if id == "c" && term == 1 {
				return nil
			}
			return ErrExternalFence
		}
		net.configs[id] = cfg
		net.restart(t, id)
	}
	c := net.nodes["c"]
	want(t, c.Promote(t.Context(), 1), ErrExternalFence)
	want(t, c.PromoteExternallyFenced(t.Context(), 2), ErrExternalFence)
	must(t, c.PromoteExternallyFenced(t.Context(), 1))
}

func TestMutualChallengeReplayAndVersionBarrier(t *testing.T) {
	net := cluster(t)
	a, c := net.nodes["a"], net.nodes["c"]
	i, h := a.Begin("c")
	r, challenge, err := c.Challenge(h)
	must(t, err)
	proof, err := i.Join(challenge)
	must(t, err)
	ack, err := r.Accept(proof)
	must(t, err)
	must(t, i.Finish(ack))
	_, err = r.Accept(proof)
	want(t, err, ErrAuthentication)
	replay, fresh, err := c.Challenge(h)
	must(t, err)
	if fresh.Hello.Nonce == challenge.Hello.Nonce {
		t.Fatal("reused challenge")
	}
	_, err = replay.Accept(proof)
	want(t, err, ErrAuthentication)
	other, h2 := a.Begin("c")
	if h2.Nonce == h.Nonce {
		t.Fatal("reused hello")
	}
	_, err = other.Join(challenge)
	want(t, err, ErrAuthentication)
	for _, v := range []Version{{}, {2, 3, h.Version.ManifestDigest}, {3, 2, h.Version.ManifestDigest}, {3, 3, Digest{7}}} {
		bad := h
		bad.Version = v
		_, _, err := c.Challenge(bad)
		checkVersion(t, err)
		initiator, _ := a.Begin("c")
		challenge.Hello.Version = v
		_, err = initiator.Join(challenge)
		checkVersion(t, err)
	}
	for _, change := range []func(*Hello){func(h *Hello) { h.Role = Sentinel }, func(h *Hello) { h.ClusterID += "x" }, func(h *Hello) { h.MembershipGen++ }, func(h *Hello) { h.Nonce = Digest{} }} {
		bad := h
		change(&bad)
		_, _, err := c.Challenge(bad)
		want(t, err, ErrAuthentication)
	}
	_, err = c.Handle(t.Context(), "a", Digest{}, Request{Op: Grant, Term: 7})
	want(t, err, ErrAuthentication)
}

func checkVersion(t *testing.T, err error) {
	t.Helper()
	var e *IncompatibleVersionError
	if !errors.As(err, &e) || e.HTTPStatus() != http.StatusUpgradeRequired || !strings.Contains(err.Error(), "peer protocol 3, storage schema 3") {
		t.Fatal(err)
	}
}

func TestPromotionNeedsProofEvenWhenLongest(t *testing.T) {
	net := cluster(t, Member{"b", Lobe}, Member{"s", Sentinel})
	net.start(t)
	a, b, c := net.nodes["a"], net.nodes["b"], net.nodes["c"]
	write(t, c, "shared")
	must(t, a.CatchUp(t.Context(), "c"))
	must(t, b.CatchUp(t.Context(), "c"))
	write(t, c, "extension")
	must(t, a.CatchUp(t.Context(), "c"))
	net.isolated["c"] = true
	net.advance(grant)
	must(t, net.disks["a"].db.Delete(EntryKey(1), nil))
	want(t, a.Promote(t.Context(), 2), ErrPosition)
	if _, err := a.Admit(); !errors.Is(err, ErrFenced) {
		t.Fatal(err)
	}
}

func TestTieAndDelayedQuorumReplies(t *testing.T) {
	net := cluster(t, Member{"b", Lobe})
	net.start(t)
	net.isolated["c"] = true
	net.advance(grant)
	want(t, net.nodes["b"].Promote(t.Context(), 2), ErrPosition)
	net.advance(grant)
	net.intercept = func(_, _ string, q Request, _ *Reply) {
		if q.Op == Grant {
			net.advance(grant)
		}
	}
	want(t, net.nodes["a"].Promote(t.Context(), 3), ErrQuorum)
	net.advance(grant)
	net.intercept = nil
	must(t, net.nodes["a"].Promote(t.Context(), 4))
}
