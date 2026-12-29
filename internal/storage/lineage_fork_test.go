package storage

import (
	"context"
	"errors"
	"testing"

	"github.com/cockroachdb/pebble"
)

func TestResolveForkReplicatedCommit(t *testing.T) {
	ps := openTestStore(t)
	ctx := context.Background()
	ws := ps.VaultPrefix("default")
	write := func(content string) ULID {
		t.Helper()
		id, err := ps.WriteEngram(ctx, ws, &Engram{Concept: content, Content: content})
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	root, keep, rival := write("first"), write("second"), write("third")
	link := func(src ULID, rel RelType, weight float32) {
		t.Helper()
		if err := ps.WriteAssociation(ctx, ws, src, root, &Association{TargetID: root, RelType: rel, Weight: weight}); err != nil {
			t.Fatal(err)
		}
	}
	link(keep, RelSupersedes, 1)
	link(rival, RelSupersedes, 1)
	link(rival, RelSupersedes, 0.6)
	link(rival, RelSupports, 0.8)
	ps.DrainProvenance()
	failed := errors.New("replication refused")
	plan := ForkResolution{Root: root, Keep: keep, Rivals: []ULID{rival}, Retire: true}
	ps.repLogCommit = func(_ *pebble.Batch, commit func() error) error { return failed }
	if err := ps.ResolveFork(ctx, ws, plan); !errors.Is(err, failed) {
		t.Fatalf("replication failure: %v", err)
	}
	if ids, err := ps.SupersedersOf(ctx, ws, root); err != nil || len(ids) != 2 {
		t.Fatalf("edges after refusal: %v, %v", ids, err)
	}
	if eng, err := ps.GetEngram(ctx, ws, rival); err != nil || eng.State != StateActive || !eng.ValidUntil.IsZero() {
		t.Fatalf("rival after refusal: %+v, %v", eng, err)
	}
	commits := 0
	ps.repLogCommit = func(_ *pebble.Batch, commit func() error) error { commits++; return commit() }
	if err := ps.ResolveFork(ctx, ws, plan); err != nil {
		t.Fatal(err)
	}
	if commits != 1 {
		t.Fatalf("commits: %d", commits)
	}
	if ids, err := ps.SupersedersOf(ctx, ws, root); err != nil || len(ids) != 1 || ids[0] != keep {
		t.Fatalf("successors: %v, %v", ids, err)
	}
	edges, err := ps.GetAssociations(ctx, ws, []ULID{rival}, 0)
	if err != nil || len(edges[rival]) != 1 || edges[rival][0].RelType != RelSupports {
		t.Fatalf("remaining edges: %+v, %v", edges, err)
	}
	if w, err := ps.GetAssocWeight(ctx, ws, rival, root); err != nil || w != 0.8 {
		t.Fatalf("remaining weight: %v, %v", w, err)
	}
	if eng, err := ps.GetEngram(ctx, ws, rival); err != nil || eng.State != StateSoftDeleted || eng.ValidUntil.IsZero() {
		t.Fatalf("rival: %+v, %v", eng, err)
	}
}
