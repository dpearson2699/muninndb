package v2bridge_test

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/scrypster/muninndb/internal/index/fts"
	"github.com/scrypster/muninndb/internal/index/hnsw"
	"github.com/scrypster/muninndb/internal/storage"
	"github.com/scrypster/muninndb/internal/storage/keys"
	"github.com/scrypster/muninndb/internal/storage/v2bridge"
	"github.com/scrypster/muninndb/internal/types"
	"github.com/scrypster/muninndb/internal/v2/codec"
	"github.com/scrypster/muninndb/internal/v2/policy"
	v2 "github.com/scrypster/muninndb/internal/v2/storage"
	"github.com/scrypster/muninndb/internal/v2/v2test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type wrappedPins struct{ v2bridge.Backend }

func (b wrappedPins) Pin(ctx context.Context, grant policy.Grant) (v2.View, error) {
	v, err := b.Backend.Pin(ctx, grant)
	if err != nil {
		return nil, err
	}
	return struct{ v2.View }{v}, nil
}

func TestLifecycleReadsThroughWrappedView(t *testing.T) {
	ctx := t.Context()
	at := time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)
	clock := policy.NewManualClock(at.UnixNano())
	db := v2test.Open(t, v2.Options{Path: t.TempDir(), Clock: clock, BodyCacheCapacity: 4})
	s := v2bridge.New(wrappedPins{db}, clock)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	ws := s.ResolveVaultPrefix("default")
	id, err := s.WriteEngram(ctx, ws, &storage.Engram{Concept: "fruit", Content: "apricot", DedupMode: storage.DedupByContent})
	require.NoError(t, err)
	plum, err := s.Remember(ctx, ws, v2.RememberInput{Concept: "fruit", Content: "plum", UpsertKey: "second", OpID: "write-plum"})
	require.NoError(t, err)
	row, err := s.FindDuplicate(ctx, ws, storage.ContentMatch{Content: "apricot"}, at)
	require.NoError(t, err)
	require.NotNil(t, row)
	require.Equal(t, "apricot", row.Content)
	aged, err := s.RetentionCandidates(ctx, ws, at.Add(time.Second), 10)
	require.NoError(t, err)
	require.Len(t, aged.Candidates, 2)
	capacity, err := s.CapacityCandidates(ctx, ws, 1, time.Time{})
	require.NoError(t, err)
	require.Equal(t, 1, capacity.Excess)

	t.Run("read", func(t *testing.T) {
		got, err := s.GetEngram(ctx, ws, id)
		require.NoError(t, err)
		require.Equal(t, id, got.ID)
		require.Equal(t, "apricot", got.Content)
		require.Equal(t, at.UnixNano(), s.EngramLastAccessNs(ws, id))
	})
	t.Run("key", func(t *testing.T) {
		owner, err := s.GetUpsertKey(ctx, ws, sha256.Sum256([]byte("second")))
		require.NoError(t, err)
		require.Equal(t, storage.ULID(plum.ID), owner)
	})
	t.Run("retry", func(t *testing.T) {
		receipt, err := s.CheckIdempotency(ctx, "write-plum")
		require.NoError(t, err)
		require.NotNil(t, receipt)
		require.Equal(t, storage.ULID(plum.ID).String(), receipt.EngramID)
	})
	t.Run("keywords", func(t *testing.T) {
		live, shadows, err := fts.NewV2Index(s).SearchLive(ctx, ws, "fruit", 2, func(key [16]byte) bool { return key == plum.ID }, 2)
		require.NoError(t, err)
		require.Len(t, live, 1)
		require.Equal(t, [16]byte(id), live[0].ID)
		require.Len(t, shadows, 1)
		require.Equal(t, plum.ID, shadows[0].ID)
	})
	t.Run("metrics", func(t *testing.T) {
		assert.Positive(t, s.DiskSize())
		require.Positive(t, s.Metrics().DiskSpaceUsage())
	})
	t.Run("checkpoint", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "pebble-v2")
		vault, err := s.Pin(ctx, ws)
		require.NoError(t, err)
		defer vault.Close()
		require.ErrorIs(t, vault.Checkpoint(path), policy.ErrPermissionDenied)
		require.NoError(t, s.Checkpoint(path))
		copyDB := v2test.Open(t, v2.Options{Path: path, Clock: clock})
		restored := v2bridge.New(copyDB, clock)
		defer restored.Close()
		got, err := restored.GetEngram(ctx, restored.ResolveVaultPrefix("default"), id)
		require.NoError(t, err)
		require.Equal(t, "apricot", got.Content)
	})

	event, cred := storage.ULID{1}, [8]byte{2}
	day := at.Unix() / 86400
	require.NoError(t, s.PutRecallEvent(ctx, ws, v2.RecallEventInput{
		Event:     &codec.RecallEvent{ID: event, Context: []string{"fruit"}},
		Label:     &codec.RecallLabel{EventID: event, EngramID: id, CredHash: cred, Polarity: 1},
		DayMarker: &codec.RecallDayMarker{DayID: keys.RecallDayEventID(day), EngramID: id, CredHash: cred, Posts: 2},
	}))
	t.Run("event", func(t *testing.T) {
		got, err := s.GetRecallEvent(ctx, ws, event, storage.RecallPurposeLabel)
		require.NoError(t, err)
		require.Equal(t, []string{"fruit"}, got.Context)
	})
	stop := errors.New("stop scan")
	t.Run("labels", func(t *testing.T) {
		err := s.ScanRecallLabels(ctx, ws, storage.RecallPurposeLabel, func(r storage.RecallLabelRow) error {
			require.Equal(t, event, r.EventID)
			require.Equal(t, id, r.EngramID)
			require.Equal(t, cred, r.LabelCred)
			require.EqualValues(t, 1, r.Label.Polarity)
			return stop
		})
		require.ErrorIs(t, err, stop)
	})
	t.Run("markers", func(t *testing.T) {
		err := s.ScanRecallDayMarkers(ctx, ws, day, day, func(key storage.ULID, hash [8]byte, marker *storage.RecallDayMarker) error {
			require.Equal(t, id, key)
			require.Equal(t, cred, hash)
			require.EqualValues(t, 2, marker.Posts)
			return stop
		})
		require.ErrorIs(t, err, stop)
	})
	t.Run("snapshot", func(t *testing.T) {
		snap, closer, err := s.ReadSnapshot(ctx, ws)
		require.NoError(t, err)
		defer closer.Close()
		require.NotEqual(t, storage.TrustUntrusted, row.Trust)
		require.NoError(t, s.UpdateTrust(ctx, ws, id, storage.TrustUntrusted))
		got, err := s.GetEngramUncached(snap, ws, id)
		require.NoError(t, err)
		require.Equal(t, row.Trust, got.Trust)
		current, err := s.GetEngramUncached(ctx, ws, id)
		require.NoError(t, err)
		require.Equal(t, storage.TrustUntrusted, current.Trust)
	})
	t.Run("archived associations", func(t *testing.T) {
		require.NoError(t, s.UpdateAssocWeight(ctx, ws, id, plum.ID, .8, 9))
		clock.Advance(10 * time.Hour)
		_, err := s.DecayAssocWeights(ctx, ws, time.Hour, .05, .1)
		require.NoError(t, err)
		restored, err := s.RestoreArchivedEdges(ctx, ws, id, 1)
		require.NoError(t, err)
		require.Equal(t, [][16]byte{plum.ID}, restored)
		require.False(t, s.ArchiveBloomMayContain(id))
	})
}

func TestBatchSupersessionEffectiveTime(t *testing.T) {
	f := open(t, t.TempDir())
	ctx, ws := t.Context(), f.ws
	for _, evolve := range []bool{false, true} {
		for _, closed := range []bool{false, true} {
			t.Run(fmt.Sprintf("evolve=%t/closed=%t", evolve, closed), func(t *testing.T) {
				old := f.write(t, "earlier")
				f.clock.Advance(2 * time.Hour)
				effective := time.Unix(0, f.clock.NowUnixNano()).UTC().Add(-time.Hour)
				want := effective
				if closed {
					want = effective.Add(-time.Minute)
					_, err := f.StampValidUntil(ctx, ws, old, want, false)
					require.NoError(t, err)
				}
				b := f.NewBatch()
				e := &storage.Engram{Concept: "revision", Content: "updated"}
				require.NoError(t, b.WriteEngram(ctx, ws, e))
				require.NoError(t, b.WriteAssociation(ctx, ws, e.ID, old, &storage.Association{RelType: storage.RelSupersedes, Weight: 1}))
				if evolve {
					require.NoError(t, b.SupersedeEngram(ctx, ws, old, effective))
				} else {
					require.NoError(t, b.StampValidUntil(ctx, ws, old, effective, true))
				}
				require.NoError(t, b.Commit())
				got, err := f.GetEngram(ctx, ws, old)
				require.NoError(t, err)
				require.Equal(t, want, got.ValidUntil)
				require.Equal(t, evolve, got.State == storage.StateSoftDeleted)
			})
		}
	}
	f.check(t)
}

func TestReopenValidity(t *testing.T) {
	f := open(t, t.TempDir())
	ctx, ws := t.Context(), f.ws
	key := f.write(t, "orchard")
	now := time.Unix(0, f.clock.NowUnixNano())
	idx := fts.NewV2Index(f.Store)
	for _, batch := range []bool{false, true} {
		_, err := f.StampValidUntil(ctx, ws, key, now, false)
		require.NoError(t, err)
		if batch {
			b := f.NewBatch()
			require.NoError(t, b.StampValidUntil(ctx, ws, key, time.Time{}, false))
			require.NoError(t, b.Commit())
		} else {
			changed, err := f.StampValidUntil(ctx, ws, key, time.Time{}, false)
			require.NoError(t, err)
			require.True(t, changed)
		}
		got, err := f.GetEngram(ctx, ws, key)
		require.NoError(t, err)
		assert.True(t, got.ValidUntil.IsZero(), got.ValidUntil)
		assert.False(t, got.IsExpired(now))
		hits, err := idx.Search(ctx, ws, "orchard", 1)
		require.NoError(t, err)
		require.Len(t, hits, 1)
		changed, err := f.StampValidUntil(ctx, ws, key, time.Time{}, false)
		require.NoError(t, err)
		require.False(t, changed)
	}
	f.check(t)
}

func TestMetadataAndDeletion(t *testing.T) {
	f := open(t, t.TempDir())
	ctx, ws := t.Context(), f.ws
	key := f.write(t, "orchard")
	require.NoError(t, f.UpdateTrust(ctx, ws, key, storage.TrustVerified))
	updated := time.Unix(0, f.clock.NowUnixNano()).UTC().Add(time.Minute)
	accessed := updated.Add(time.Minute)
	f.clock.Advance(time.Hour)
	require.NoError(t, f.UpdateMetadata(ctx, ws, key, &storage.EngramMeta{State: storage.StateActive, AccessCount: 9, LastAccess: accessed, UpdatedAt: updated}))
	got, err := f.GetEngram(ctx, ws, key)
	require.NoError(t, err)
	assert.Equal(t, storage.TrustVerified, got.Trust)
	assert.Equal(t, uint32(9), got.AccessCount)
	assert.Equal(t, updated, got.UpdatedAt)
	assert.Equal(t, accessed, got.LastAccess)
	deleted, err := f.SoftDeleteLocked(ctx, ws, key)
	require.NoError(t, err)
	assert.Equal(t, storage.StateSoftDeleted, deleted.State)
	f.check(t)
}

func TestEntityEquivalentSpellings(t *testing.T) {
	f := open(t, t.TempDir())
	ctx, ws := t.Context(), f.ws
	key := f.write(t, "orchard")
	require.NoError(t, f.WriteEntityEngramLink(ctx, ws, key, "pear"))
	before, err := f.GetEntityRecord(ctx, ws, "pear")
	require.NoError(t, err)
	require.NotNil(t, before)
	f.clock.Advance(time.Hour)
	require.NoError(t, f.RelinkEntityEngramLink(ctx, ws, key, "pear", "ｐｅａｒ"))
	after, err := f.GetEntityRecord(ctx, ws, "pear")
	require.NoError(t, err)
	require.Equal(t, before, after)
}

func TestRecentActiveBucketCut(t *testing.T) {
	f := open(t, t.TempDir())
	ctx, ws := t.Context(), f.ws
	best := f.write(t, "best")
	require.NoError(t, f.UpdateRelevance(ctx, ws, best, 1, 30))
	f.write(t, "older")
	f.clock.Advance(time.Hour)
	newest := f.write(t, "newest")
	got, err := f.RecentActive(ctx, ws, 2)
	require.NoError(t, err)
	require.Equal(t, []storage.ULID{best, newest}, got)
}

func TestMutationErrors(t *testing.T) {
	f := open(t, t.TempDir())
	ctx, ws := t.Context(), f.ws
	key, missing := f.write(t, "orchard"), storage.ULID{1}
	_, err := f.StampValidUntil(ctx, ws, missing, time.Time{}, false)
	assert.ErrorIs(t, err, storage.ErrNotFound)
	assert.ErrorIs(t, f.WriteAssociation(ctx, ws, key, missing, &storage.Association{RelType: storage.RelSupports}), storage.ErrDanglingEndpoint)
	_, _, err = f.UpdateConfidenceWithContradiction(ctx, ws, missing, .1, key, true)
	assert.ErrorIs(t, err, storage.ErrNotFound)
	require.NoError(t, f.SoftDelete(ctx, ws, key))
	for k, want := range map[storage.ULID]error{missing: storage.ErrNotFound, key: storage.ErrRestoreRequired} {
		b := f.NewBatch()
		require.NoError(t, b.UpdateEngramState(ctx, ws, k, storage.StateActive))
		assert.ErrorIs(t, b.Commit(), want)
	}
}

func TestStagedWeightCollisions(t *testing.T) {
	f := open(t, t.TempDir())
	ctx, ws := t.Context(), f.ws
	for range 20 {
		a, b := f.write(t, "left"), f.write(t, "right")
		link := func(rel codec.RelType) v2.Prepared {
			p, err := v2.PrepareLink(v2.LinkInput{SourceID: a, TargetID: b, RelType: rel, Weight: .8}, f.clock)
			require.NoError(t, err)
			return p
		}
		update, err := v2.PrepareUpdateAssocWeights([]v2.AssocWeightUpdate{{AssociationKey: v2.AssociationKey{Src: a, Dst: b, RelType: codec.RelCoActivated}, Weight: .8, CountDelta: 1}})
		require.NoError(t, err)
		batch, err := v2.PrepareBatch(link(codec.RelSupports), link(codec.RelCoActivated), update)
		require.NoError(t, err)
		commit, err := f.Submit(ctx, ws, batch)
		require.NoError(t, err)
		assert.Equal(t, []int{0}, commit.Result.([]any)[2].(v2.AssocUpdateResult).CollisionSkips)
	}
}

type oversizedIndex struct{ *v2bridge.Store }

func (oversizedIndex) SubmitPinned(context.Context, v2.Stamp, v2.Prepared) (v2.Commit, error) {
	return v2.Commit{}, v2.ErrTooLarge
}

func TestVectorEligibility(t *testing.T) {
	f := open(t, t.TempDir())
	ctx, ws := t.Context(), f.ws
	space, err := f.RegisterSpace(ctx, ws, codec.SpaceSpec{Provider: "local", Model: "primary", Dim: 2})
	require.NoError(t, err)
	require.NoError(t, f.SetActiveSpacePtr(ctx, ws, codec.ActiveSpacePtr{Epoch: 1, HasServing: true, ServingSpaceID: space.SpaceID}, 0))
	a, b := f.write(t, "apple", 1, 0), f.write(t, "pear", 0, 1)
	idx := hnsw.NewV2Registry(oversizedIndex{f.Store}, hnsw.NewMemoryBudget(1<<20))
	defer idx.Close()
	assert.NoError(t, idx.RebuildVault(ws))
	assert.NotNil(t, idx.RebuildStatus(ws))
	assert.Equal(t, 2, idx.TotalVectors())
	var mismatch *types.DimMismatchError
	assert.ErrorAs(t, idx.Insert(ctx, ws, a, []float32{1, 0, 0}), &mismatch)
	batch := f.NewBatch()
	require.NoError(t, batch.UpdateEngramState(ctx, ws, b, storage.StateArchived))
	require.NoError(t, batch.Commit())
	q := []float32{1, 0}
	live, shadow, _, err := idx.SearchLive(ctx, ws, q, 2, nil, 2)
	require.NoError(t, err)
	if assert.Len(t, live, 1) {
		assert.Equal(t, [16]byte(a), live[0].ID)
	}
	if assert.Len(t, shadow, 1) {
		assert.Equal(t, [16]byte(b), shadow[0].ID)
	}
	require.NoError(t, f.SoftDelete(ctx, ws, a))
	historical := func(n int) {
		t.Helper()
		hits, err := idx.Search(ctx, ws, q, 2)
		require.NoError(t, err)
		assert.Len(t, hits, n)
	}
	historical(1)
	_, err = f.StampValidUntil(ctx, ws, a, time.Unix(0, f.clock.NowUnixNano()), true)
	require.NoError(t, err)
	historical(2)
	live, shadow, _, err = idx.SearchLive(ctx, ws, q, 2, nil, 2)
	require.NoError(t, err)
	require.Empty(t, live)
	require.Len(t, shadow, 2)
	_, err = f.StampValidUntil(ctx, ws, a, time.Time{}, false)
	require.NoError(t, err)
	historical(1)
	f.check(t)
}
