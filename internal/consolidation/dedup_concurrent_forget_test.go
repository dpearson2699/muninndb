package consolidation

import (
	"context"
	"fmt"
	"slices"
	"testing"

	"github.com/scrypster/muninndb/internal/engine"
	"github.com/scrypster/muninndb/internal/index/fts"
	"github.com/scrypster/muninndb/internal/storage"
	"github.com/scrypster/muninndb/internal/storage/v2bridge"
	"github.com/scrypster/muninndb/internal/v2/codec"
	"github.com/scrypster/muninndb/internal/v2/policy"
	v2 "github.com/scrypster/muninndb/internal/v2/storage"
	"github.com/scrypster/muninndb/internal/v2/v2test"
	"github.com/stretchr/testify/require"
)

func TestDedup_ConcurrentForgetOfRepresentativeSticks(t *testing.T) {
	store, _, cleanup := testStoreWithDB(t)
	defer cleanup()

	ctx := context.Background()
	vault := "dedup_concurrent_forget"
	wsPrefix := store.ResolveVaultPrefix(vault)
	embed := []float32{0, 1, 0, 0}

	repID := writeEngramWithEmbedding(t, ctx, store, nil, wsPrefix, &storage.Engram{
		Concept: "rep", Content: "hive scale reading logged", Confidence: 0.9, Relevance: 0.9,
		Stability: 30, Embedding: embed, AccessCount: 5,
	})
	for i := 0; i < 3; i++ {
		writeEngramWithEmbedding(t, ctx, store, nil, wsPrefix, &storage.Engram{
			Concept: fmt.Sprintf("dup-%c", 'a'+i), Content: "hive scale reading logged",
			Confidence: 0.5, Relevance: 0.5, Stability: 30, Embedding: embed,
		})
	}

	_, candidates, err := scanDedupVault(ctx, store, wsPrefix, vault)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.SoftDelete(ctx, wsPrefix, repID); err != nil {
		t.Fatal(err)
	}

	w := NewWorker(&mockEngineInterface{store: store})
	report := &ConsolidationReport{Vault: vault}
	if err := w.deduplicate(ctx, wsPrefix, report, candidates); err != nil {
		t.Fatal(err)
	}
	if report.MergedEngrams != 0 {
		t.Errorf("merged %d, want 0", report.MergedEngrams)
	}
	for _, candidate := range candidates {
		if candidate.ID == repID {
			continue
		}
		row, err := store.GetEngramUncached(ctx, wsPrefix, candidate.ID)
		if err != nil {
			t.Fatal(err)
		}
		if row.State != storage.StateActive {
			t.Errorf("member %s is %s after winner was forgotten", candidate.ID, row.State)
		}
	}

	rep, err := store.GetEngramUncached(ctx, wsPrefix, repID)
	if err != nil {
		t.Fatal(err)
	}
	if rep.State != storage.StateSoftDeleted {
		t.Fatalf("representative state = %v after a forget committed during the pass: dedup's frequency bump reverted it", rep.State)
	}
	if rep.AccessCount != 5 {
		t.Fatalf("representative AccessCount = %d, want 5", rep.AccessCount)
	}
}

func TestDedupOnlyAbsorbsLiveMembersOnce(t *testing.T) {
	ctx := t.Context()
	store, _, cleanup := testStoreWithDB(t)
	defer cleanup()
	idx := fts.NewV2Index(store)
	eng := engine.NewEngine(engine.EngineConfig{Store: store, FTSIndex: idx})
	defer eng.Stop()
	const vault = "dedup"
	ws := store.ResolveVaultPrefix(vault)
	var ids []storage.ULID
	for i, tag := range []string{"old", "shared", "discarded", "retired"} {
		row := &storage.Engram{
			Concept: "hive", Content: "hive scale reading", Tags: []string{tag},
			Confidence: 1 - float32(i)/10, Relevance: .8, Embedding: []float32{1, 0, 0},
		}
		id, err := store.WriteEngram(ctx, ws, row)
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}
	_, candidates, err := scanDedupVault(ctx, store, ws, vault)
	if err != nil {
		t.Fatal(err)
	}
	if err := eng.UpdateTags(ctx, vault, ids[0], []string{"current", "shared"}); err != nil {
		t.Fatal(err)
	}
	if err := eng.UpdateTags(ctx, vault, ids[1], []string{"shared", "savannah"}); err != nil {
		t.Fatal(err)
	}
	if err := store.SoftDelete(ctx, ws, ids[2]); err != nil {
		t.Fatal(err)
	}
	if err := eng.UpdateLifecycleState(ctx, vault, ids[3].String(), "archived"); err != nil {
		t.Fatal(err)
	}

	w := NewWorker(eng)
	for _, want := range []int{1, 0} {
		report := &ConsolidationReport{Vault: vault}
		if err := w.deduplicate(ctx, ws, report, candidates); err != nil {
			t.Fatal(err)
		}
		if len(report.Errors) > 0 || report.MergedEngrams != want {
			t.Fatalf("want %d merges, got %+v", want, report)
		}
	}
	rep, err := store.GetEngramUncached(ctx, ws, ids[0])
	if err != nil {
		t.Fatal(err)
	}
	if rep.AccessCount != 1 || !slices.Equal(rep.Tags, []string{"current", "shared", "savannah"}) {
		t.Fatalf("survivor count=%d tags=%v", rep.AccessCount, rep.Tags)
	}
	hits, err := idx.Search(ctx, ws, "savannah", 10)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.ContainsFunc(hits, func(hit fts.ScoredID) bool { return hit.ID == ids[0] }) {
		t.Fatal("merged tag does not find survivor")
	}
}

type unreadableMember struct {
	*v2.Store
	key storage.ULID
}
type memberView struct {
	v2.View
	key storage.ULID
}
type memberReader struct {
	v2.MemoryReader
	key storage.ULID
}

func (b *unreadableMember) Pin(ctx context.Context, g policy.Grant) (v2.View, error) {
	v, err := b.Store.Pin(ctx, g)
	if err != nil || b.key == (storage.ULID{}) {
		return v, err
	}
	return memberView{v, b.key}, nil
}
func (v memberView) Memories() v2.MemoryReader { return memberReader{v.View.Memories(), v.key} }
func (r memberReader) Get(id [16]byte) (*codec.HeaderV2, string, bool, error) {
	if id == r.key {
		return nil, "", false, codec.ErrMalformedPayload
	}
	return r.MemoryReader.Get(id)
}

func TestDedupArchiveRequiresCompleteClusterWrite(t *testing.T) {
	for _, failure := range []string{"missing survivor", "unreadable last member"} {
		t.Run(failure, func(t *testing.T) {
			ctx := t.Context()
			backend := &unreadableMember{Store: v2test.New(t)}
			store := v2bridge.New(backend, policy.NewSystemClock())
			const vault = "dedup"
			ws := store.ResolveVaultPrefix(vault)
			for range 3 {
				_, err := store.WriteEngram(ctx, ws, &storage.Engram{
					Concept: "hive", Content: "hive scale reading",
					Confidence: .9, Relevance: .8, Embedding: []float32{1, 0, 0},
				})
				if err != nil {
					t.Fatal(err)
				}
			}
			_, candidates, err := scanDedupVault(ctx, store, ws, vault)
			if err != nil || len(candidates) != 3 {
				t.Fatalf("scan returned %d candidates: %v", len(candidates), err)
			}
			if failure == "missing survivor" {
				_, err = store.DeleteEngram(ctx, ws, candidates[0].ID)
			} else {
				backend.key = candidates[2].ID
			}
			if err != nil {
				t.Fatal(err)
			}
			w := NewWorker(&mockEngineInterface{store: store})
			report := &ConsolidationReport{}
			if err := w.deduplicate(ctx, ws, report, candidates); err != nil {
				t.Fatal(err)
			}
			if report.MergedEngrams != 0 || len(report.Errors) != 1 {
				t.Fatalf("want one error and no merges: %+v", report)
			}
			other, err := store.GetEngramUncached(ctx, ws, candidates[1].ID)
			if err != nil {
				t.Fatal(err)
			}
			if other.State != storage.StateActive {
				t.Fatalf("failed merge left the first duplicate %v", other.State)
			}
		})
	}
}

func TestDreamRejectsStaleMerge(t *testing.T) {
	for _, change := range []string{"edit after scan", "change member trust after scan", "pause winner after scan", "forget winner at commit", "replace member vector at commit"} {
		t.Run(change, func(t *testing.T) {
			ctx := t.Context()
			db := v2test.New(t)
			publisher := &v2test.Publisher{Store: db}
			store := v2bridge.New(publisher, policy.NewSystemClock())
			other := v2bridge.New(db, policy.NewSystemClock())
			const vault = "notes"
			ws := store.ResolveVaultPrefix(vault)
			rows := dreamRows(2)
			rows[1].Tags = []string{"loser"}
			winner := writeEngramWithEmbedding(t, ctx, store, db, ws, &rows[0])
			member := writeEngramWithEmbedding(t, ctx, store, db, ws, &rows[1])
			_, candidates, err := scanDedupVault(ctx, store, ws, vault)
			require.NoError(t, err)
			require.Len(t, candidates, 2)
			switch change {
			case "edit after scan":
				rows[1].Content = "Paris is not the capital."
				require.NoError(t, other.EditInput(ctx, ws, &rows[1]))
			case "change member trust after scan":
				require.NoError(t, other.UpdateTrust(ctx, ws, member, storage.TrustVerified))
			case "pause winner after scan":
				paused := storage.StatePaused
				_, err = other.CompareAndSet(ctx, ws, winner, storage.CASCondition{}, storage.CASMutation{State: &paused})
				require.NoError(t, err)
			case "forget winner at commit":
				publisher.BeforeSubmit = func() error {
					publisher.BeforeSubmit = nil
					return other.SoftDelete(ctx, ws, winner)
				}
			case "replace member vector at commit":
				publisher.BeforeSubmit = func() error {
					publisher.BeforeSubmit = nil
					return other.UpdateEmbedding(ctx, ws, member, dreamVector(1, 1))
				}
			}
			w := NewWorker(&mockEngineInterface{store: store})
			report := &ConsolidationReport{Vault: vault}
			require.NoError(t, w.deduplicate(ctx, ws, report, candidates))
			require.Nil(t, publisher.BeforeSubmit)
			require.Empty(t, report.Errors)
			require.Zero(t, report.MergedEngrams)
			survivor, err := store.GetEngramUncached(ctx, ws, winner)
			require.NoError(t, err)
			require.Empty(t, survivor.Tags)
			require.Zero(t, survivor.AccessCount)
			live, err := store.GetEngramUncached(ctx, ws, member)
			require.NoError(t, err)
			require.Equal(t, storage.StateActive, live.State)
		})
	}
}
