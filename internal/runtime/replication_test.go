package runtime_test

import (
	"bytes"
	"context"
	"testing"
	"time"

	rt "github.com/scrypster/muninndb/internal/runtime"
	"github.com/scrypster/muninndb/internal/v2/policy"
	"github.com/scrypster/muninndb/internal/v2/replication"
	"github.com/scrypster/muninndb/internal/v2/storage"
	"github.com/stretchr/testify/require"
)

type network struct {
	nodes     map[string]*rt.Runtime
	blocked   string
	confirm   func()
	snapshots int
}
type transport struct {
	id  string
	net *network
}

func (p transport) Call(ctx context.Context, to string, key replication.Digest, q replication.Request) (replication.Reply, error) {
	if p.net.blocked == to || p.net.blocked == p.id {
		return replication.Reply{}, replication.ErrUnavailable
	}
	if q.Op == replication.Confirm && p.net.confirm != nil {
		p.net.confirm()
	}
	reply, err := p.net.nodes[to].Replication.Handle(ctx, p.id, key, q)
	if reply.Snapshot != nil {
		p.net.snapshots++
	}
	return reply, err
}

func connect(t *testing.T, n *network, id string) {
	for peer, other := range n.nodes {
		if peer == id {
			continue
		}
		init, h := n.nodes[id].Replication.Begin(peer)
		responder, challenge, err := other.Replication.Challenge(h)
		require.NoError(t, err)
		proof, err := init.Join(challenge)
		require.NoError(t, err)
		ack, err := responder.Accept(proof)
		require.NoError(t, err)
		require.NoError(t, init.Finish(ack))
	}
}

func cluster(t *testing.T) (*network, map[string]rt.Config, *policy.ManualClock) {
	n := &network{nodes: map[string]*rt.Runtime{}}
	configs := map[string]rt.Config{}
	clock := policy.NewManualClock(1700000000000000000)
	secret := bytes.Repeat([]byte{42}, 32)
	auth, err := storage.NewHMACSnapshotAuthenticator(secret)
	require.NoError(t, err)
	members := []replication.Member{{ID: "a", Role: replication.Cortex}, {ID: "b", Role: replication.Lobe}, {ID: "c", Role: replication.Lobe}}
	p := replication.Policy{ClusterID: "fixture", MembershipGen: 1, ManifestDigest: replication.Digest{7}, Members: members, GrantDuration: time.Second}
	for _, member := range members {
		id := member.ID
		cfg := config()
		cfg.Storage.Clock = clock
		cfg.Storage.SnapshotAuth = auth
		cfg.Cluster = &rt.ClusterConfig{Node: replication.Config{Policy: p, ID: id, Secret: secret}, Transport: transport{id, n}, Wait: func(ctx context.Context, d time.Duration) error { clock.Advance(d); return ctx.Err() }}
		configs[id] = cfg
		n.nodes[id] = openRuntime(t, cfg)
		connect(t, n, id)
	}
	return n, configs, clock
}

func TestClusterHandoffPrunedGapAndLease(t *testing.T) {
	n, cfg, clock := cluster(t)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	a, b, c := n.nodes["a"], n.nodes["b"], n.nodes["c"]
	cmd, err := storage.PrepareCreateVault("paused", clock)
	require.NoError(t, err)
	admin := grant(t, a, "")
	_, err = a.Submit(ctx, admin, cmd)
	require.ErrorIs(t, err, replication.ErrFenced)
	require.NoError(t, a.Replication.Promote(ctx, 1))
	g := vault(t, a, cfg["a"], "replicated")
	id := remember(t, a, cfg["a"], g, [32]byte{}, 1, nil)
	for _, peer := range []*rt.Runtime{b, c} {
		require.NoError(t, peer.Replication.CatchUp(ctx, "a"))
		require.Equal(t, id, resolve(t, peer, g, id).ResolvedID)
	}
	n.confirm = func() {
		_, err := a.Submit(ctx, admin, cmd)
		require.ErrorIs(t, err, replication.ErrFenced)
	}
	handoff, err := a.Replication.Handoff(ctx, "transfer", "b")
	require.NoError(t, err)
	require.Equal(t, uint64(2), handoff.Final.Seq)
	_, err = a.Submit(ctx, admin, cmd)
	require.ErrorIs(t, err, replication.ErrFenced)
	newest := remember(t, b, cfg["b"], g, [32]byte{}, 2, nil)
	for _, peer := range []*rt.Runtime{a, c} {
		require.NoError(t, peer.Replication.CatchUp(ctx, "b"))
	}
	newest = remember(t, b, cfg["b"], g, [32]byte{}, 4, nil)
	clock.Advance(replication.MaxAge + time.Second)
	_, err = b.Submit(ctx, admin, cmd)
	require.ErrorIs(t, err, replication.ErrFenced)
	require.NoError(t, b.Replication.Promote(ctx, 3))
	require.NoError(t, b.Replication.Prune(ctx))
	require.NoError(t, c.Close(ctx))
	fresh := cfg["c"]
	fresh.Storage.FS = config().Storage.FS
	c = openRuntime(t, fresh)
	n.nodes["c"] = c
	connect(t, n, "c")
	require.NoError(t, c.Replication.CatchUp(ctx, "b"))
	require.Equal(t, 1, n.snapshots)
	require.Equal(t, newest, resolve(t, c, g, newest).ResolvedID)
	next := remember(t, b, cfg["b"], g, [32]byte{}, 3, nil)
	require.NoError(t, c.Replication.CatchUp(ctx, "b"))
	require.Equal(t, next, resolve(t, c, g, next).ResolvedID)
}

func TestDeposedLeaderHaltPersists(t *testing.T) {
	n, cfg, clock := cluster(t)
	ctx := t.Context()
	a, b, c := n.nodes["a"], n.nodes["b"], n.nodes["c"]
	require.NoError(t, a.Replication.Promote(ctx, 1))
	g := vault(t, a, cfg["a"], "replicated")
	require.NoError(t, b.Replication.CatchUp(ctx, "a"))
	require.NoError(t, c.Replication.CatchUp(ctx, "a"))
	n.blocked = "a"
	remember(t, a, cfg["a"], g, [32]byte{}, 1, nil)
	clock.Advance(2 * time.Second)
	require.NoError(t, b.Replication.Promote(ctx, 2))
	remember(t, b, cfg["b"], g, [32]byte{}, 2, nil)
	n.blocked = ""
	require.ErrorIs(t, a.Replication.CatchUp(ctx, "b"), replication.ErrHalted)
	require.NoError(t, a.Close(ctx))
	a = openRuntime(t, cfg["a"])
	state, status := a.Replication.Status()
	require.True(t, state.Halted)
	require.Equal(t, 503, status)
	require.ErrorIs(t, a.Replication.Promote(ctx, 3), replication.ErrFenced)
}
