package v2bridge_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"os"
	"testing"
	"time"

	"github.com/cockroachdb/pebble/vfs"
	"github.com/scrypster/muninndb/internal/runtime"
	"github.com/scrypster/muninndb/internal/storage"
	"github.com/scrypster/muninndb/internal/storage/keys"
	"github.com/scrypster/muninndb/internal/storage/v2bridge"
	"github.com/scrypster/muninndb/internal/v2/calibration"
	"github.com/scrypster/muninndb/internal/v2/codec"
	"github.com/scrypster/muninndb/internal/v2/lineage"
	"github.com/scrypster/muninndb/internal/v2/policy"
	v2 "github.com/scrypster/muninndb/internal/v2/storage"
	"github.com/scrypster/muninndb/internal/v2/v2test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var _ v2bridge.Backend = (*runtime.Runtime)(nil)

func TestVaultTransfer(t *testing.T) {
	f := open(t, t.TempDir())
	ctx, ws := t.Context(), f.ws
	spec := codec.SpaceSpec{Provider: "local", EndpointID: "test", Model: "primary", ModelRev: "1", Dim: 2, Pooling: "mean", Truncation: "right", Normalization: "unit", Quantization: "none"}
	reg, err := f.RegisterSpace(ctx, ws, spec)
	require.NoError(t, err)
	require.NoError(t, f.SetActiveSpacePtr(ctx, ws, codec.ActiveSpacePtr{HasServing: true, ServingSpaceID: reg.SpaceID, Epoch: 1}, 0))
	a := f.write(t, "orchard", 1, 0)
	b := f.write(t, "pear", 0, 1)
	legacy := f.write(t, "apple", 1, 0)
	_, err = f.PutVector(ctx, ws, legacy, reg.SpaceID, codec.Vector{
		InputRev: 1, Origin: codec.VectorOriginLegacyUnattributed, Codec: codec.VectorCodecRawFloat32, Dim: 2, Float32: []float32{0, 1},
	})
	require.NoError(t, err)
	require.NoError(t, f.WriteAssociation(ctx, ws, a, b, &storage.Association{RelType: storage.RelSupports, Weight: .8, Confidence: .7}))
	require.NoError(t, f.WriteOrdinal(ctx, ws, a, b, 3))
	require.NoError(t, f.WriteEntityEngramLink(ctx, ws, a, "fruit"))
	check := func(dst [8]byte) {
		t.Helper()
		require.EqualValues(t, 3, f.GetVaultCount(ctx, dst))
		got, err := f.GetEngram(ctx, dst, a)
		require.NoError(t, err)
		require.Equal(t, "orchard", got.Concept)
		vec, ok, err := f.GetVector(ctx, dst, reg.SpaceID, a)
		require.NoError(t, err)
		require.True(t, ok)
		require.Equal(t, codec.VectorOriginCaller, vec.Origin)
		require.InDelta(t, 1, vec.ToFloat32()[0], .01)
		unattributed, err := f.GetEmbedding(ctx, dst, legacy)
		require.NoError(t, err)
		require.Empty(t, unattributed)
		flags, err := f.GetDigestFlags(ctx, dst, legacy)
		require.NoError(t, err)
		assert.Zero(t, flags&v2.DigestEmbed)
		weight, err := f.GetAssocWeight(ctx, dst, a, b)
		require.NoError(t, err)
		require.InDelta(t, .8, weight, .001)
		ordinal, ok, err := f.ReadOrdinal(ctx, dst, a, b)
		require.NoError(t, err)
		require.True(t, ok)
		require.Equal(t, int32(3), ordinal)
	}
	clone := f.VaultPrefix("clone")
	n, err := f.CloneVaultData(ctx, ws, clone, nil)
	require.NoError(t, err)
	require.EqualValues(t, 3, n)
	check(clone)
	n, err = f.MergeVaultData(ctx, ws, clone, nil)
	require.NoError(t, err)
	require.Zero(t, n)
	_, err = f.CloneVaultData(ctx, ws, clone, nil)
	require.ErrorIs(t, err, v2.ErrVaultExists)
	var buf bytes.Buffer
	result, err := f.ExportVaultData(ctx, ws, "sample", storage.ExportOpts{}, &buf)
	require.NoError(t, err)
	require.EqualValues(t, 3, result.EngramCount)
	dst := f.VaultPrefix("copy")
	_, err = f.ImportVaultData(ctx, dst, "copy", storage.ImportOpts{}, bytes.NewReader(buf.Bytes()[:buf.Len()/2]))
	require.Error(t, err)
	_, _, exists := f.db.LookupVault("copy")
	require.False(t, exists)
	result, err = f.ImportVaultData(ctx, dst, "copy", storage.ImportOpts{}, &buf)
	require.NoError(t, err)
	require.EqualValues(t, 3, result.EngramCount)
	check(dst)
	work, err := f.PendingEngrams(ctx, v2.DigestEmbed|v2.DigestEmbedFailed, 10)
	require.NoError(t, err)
	var pending [][8]byte
	for _, span := range work.Ranges {
		it := f.OpenPending(ctx, span)
		for it.Next() {
			require.Equal(t, legacy, it.Engram().ID)
			pending = append(pending, it.CurrentWS())
		}
		require.NoError(t, it.Close())
	}
	require.ElementsMatch(t, [][8]byte{ws, clone, dst}, pending)
	f.check(t)
}

func TestRecordDedupAndEnrichment(t *testing.T) {
	f := open(t, t.TempDir())
	ctx, ws := t.Context(), f.ws
	var key storage.ULID
	for i := range 2 {
		got, err := f.WriteEngram(ctx, ws, &storage.Engram{Concept: "duplicate", Content: "same text", DedupMode: storage.DedupByContent, AccessCount: uint32(i + 1)})
		require.NoError(t, err)
		if i == 0 {
			key = got
		}
		require.Equal(t, key, got)
	}
	require.Equal(t, int64(1), f.GetVaultCount(ctx, ws))
	rev := uint64(1)
	_, err := f.ClaimEnrichment(ctx, ws, v2.ClaimEnrichmentInput{ID: key, Stage: 1, ExpectedInputRev: &rev, ClaimToken: "worker", ProviderGen: 1})
	require.NoError(t, err)
	summary := "summary"
	_, err = f.ApplyEnrichment(ctx, ws, v2.EnrichmentInput{ID: key, Stage: 1, ExpectedInputRev: &rev, ClaimToken: "worker", IsWorker: true, ProviderGen: 1, Summary: &summary})
	require.NoError(t, err)
	_, ok, err := f.DigestStage(ctx, ws, key, 1, [32]byte{})
	require.NoError(t, err)
	require.True(t, ok)
	got, err := f.GetEngram(ctx, ws, key)
	require.NoError(t, err)
	require.Equal(t, summary, got.Summary)
	require.Equal(t, uint32(1), got.AccessCount)
	f.check(t)
}

func TestCalibrationTiers(t *testing.T) {
	f := open(t, t.TempDir())
	ctx, ws := t.Context(), f.ws
	reg, err := f.RegisterSpace(ctx, ws, codec.SpaceSpec{Provider: "local", Model: "primary", Dim: 384})
	require.NoError(t, err)
	file, err := os.Open("../../plugin/embed/anisotropy_corpus.jsonl")
	require.NoError(t, err)
	defer file.Close()
	corpus, err := calibration.LoadCorpus(file)
	require.NoError(t, err)
	target := calibration.Target{Vault: "sample", Profile: calibration.Profile{SpaceID: reg.SpaceID, Dim: 384}, SampleRev: 1}
	stats := calibration.Stats{Mean: .2, Sigma: .1, Heads: 64, Domains: 20, Pairs: 24320, CIWidth: .02}
	stats.B = stats.Mean + 1.3*stats.Sigma
	for _, basis := range []calibration.Basis{calibration.ModelCorpusPrior, calibration.VaultCalibrated} {
		target.SampleRev++
		snap := calibration.Snapshot{Target: target, CorpusSHA256: corpus.SHA256(), EstimatorVersion: 1, Stats: stats, Basis: basis}
		require.NoError(t, f.SaveCalibrationSnapshot(ctx, ws, reg.SpaceID, snap))
		got, ok, err := f.CalibrationSnapshot(ctx, ws, reg.SpaceID)
		require.NoError(t, err)
		require.True(t, ok)
		floor, err := calibration.Resolve(target, calibration.Policy{}, got, calibration.Unavailable)
		require.NoError(t, err)
		require.Equal(t, basis, floor.Basis)
		require.Equal(t, stats.B, floor.B)
	}
	target.Profile.BundledBGEID = reg.SpaceID
	floor, err := calibration.Resolve(target, calibration.Policy{}, calibration.Snapshot{}, calibration.Unavailable)
	require.NoError(t, err)
	require.Equal(t, calibration.BundledProfile, floor.Basis)
	override := .42
	floor, err = calibration.Resolve(target, calibration.Policy{SemanticFloor: &override}, calibration.Snapshot{}, calibration.Unavailable)
	require.NoError(t, err)
	require.Equal(t, calibration.VaultOverride, floor.Basis)
	require.Equal(t, override, floor.B)
	f.check(t)
}

func TestTransferHistory(t *testing.T) {
	f := open(t, t.TempDir())
	ctx, ws := t.Context(), f.ws
	root := f.write(t, "root")
	f.clock.Advance(time.Hour)
	next, err := f.Evolve(ctx, ws, v2.EvolveInput{TargetID: root, NewConcept: "revision", NewContent: "new text"})
	require.NoError(t, err)
	other := f.write(t, "other")
	f.clock.Advance(time.Hour)
	combined, err := f.Consolidate(ctx, ws, v2.ConsolidateInput{SourceIDs: [][16]byte{next.SuccessorID, other}, Concept: "combined", Content: "summary"})
	require.NoError(t, err)
	peer := f.write(t, "peer")
	require.NoError(t, f.UpdateAssocWeight(ctx, ws, peer, combined.MergedID, .8, 9))
	f.clock.Advance(10 * time.Hour)
	_, err = f.DecayAssocWeights(ctx, ws, time.Hour, .05, .1)
	require.NoError(t, err)
	restored, err := f.RestoreArchivedEdges(ctx, ws, peer, 1)
	require.NoError(t, err)
	require.Len(t, restored, 1)
	keys := []storage.ULID{root, next.SuccessorID, other, combined.MergedID, peer}
	want, err := f.GetAssociations(ctx, ws, keys, 0)
	require.NoError(t, err)
	require.NotZero(t, want[peer][0].RestoredAt)
	require.NotEmpty(t, want[next.SuccessorID])
	f.clock.Advance(time.Hour)
	for _, mode := range []string{"clone", "merge", "import"} {
		t.Run(mode, func(t *testing.T) {
			dst := f.VaultPrefix(mode)
			switch mode {
			case "clone":
				_, err = f.CloneVaultData(ctx, ws, dst, nil)
			case "merge":
				_, err = f.MergeVaultData(ctx, ws, dst, nil)
			case "import":
				var buf bytes.Buffer
				_, err = f.ExportVaultData(ctx, ws, "sample", storage.ExportOpts{}, &buf)
				require.NoError(t, err)
				_, err = f.ImportVaultData(ctx, dst, mode, storage.ImportOpts{}, &buf)
			}
			require.NoError(t, err)
			require.Equal(t, int64(len(keys)), f.GetVaultCount(ctx, dst))
			got, err := f.GetAssociations(ctx, dst, keys, 0)
			require.NoError(t, err)
			require.Equal(t, want, got)
			v, err := f.Pin(ctx, dst)
			require.NoError(t, err)
			defer v.Close()
			for _, key := range keys[:3] {
				res, err := v.Lineage().Resolve(lineage.NewVisibilityGate(lineage.ViewPolicy{NowNs: f.clock.NowUnixNano()}, nil), key)
				require.NoError(t, err)
				require.Equal(t, combined.MergedID, res.ResolvedID)
			}
		})
	}
	f.check(t)
}

func TestTransferExistingTarget(t *testing.T) {
	f := open(t, t.TempDir())
	ctx, ws := t.Context(), f.ws
	src, shared := f.write(t, "source"), f.write(t, "shared")
	require.NoError(t, f.WriteAssociation(ctx, ws, src, shared, &storage.Association{RelType: storage.RelSupports, Weight: .8}))
	require.NoError(t, f.WriteOrdinal(ctx, ws, src, shared, 7))
	for _, mode := range []string{"merge", "import"} {
		t.Run(mode, func(t *testing.T) {
			dst := f.VaultPrefix(mode)
			_, err := f.WriteEngram(ctx, dst, &storage.Engram{ID: shared, Concept: "existing", Content: "target"})
			require.NoError(t, err)
			if mode == "merge" {
				_, err = f.MergeVaultData(ctx, ws, dst, nil)
			} else {
				var buf bytes.Buffer
				_, err = f.ExportVaultData(ctx, ws, "sample", storage.ExportOpts{}, &buf)
				require.NoError(t, err)
				_, err = f.ImportVaultData(ctx, dst, mode, storage.ImportOpts{}, &buf)
			}
			require.NoError(t, err)
			weight, err := f.GetAssocWeight(ctx, dst, src, shared)
			require.NoError(t, err)
			assert.Equal(t, float32(.8), weight)
			ordinal, ok, err := f.ReadOrdinal(ctx, dst, src, shared)
			require.NoError(t, err)
			assert.True(t, ok)
			assert.Equal(t, int32(7), ordinal)
		})
	}
	f.check(t)
}

func TestMergeCompletedByAnotherSource(t *testing.T) {
	f := open(t, t.TempDir())
	ctx := t.Context()
	ids := []storage.ULID{f.write(t, "pear"), f.write(t, "apple")}
	clone, dst := f.VaultPrefix("clone"), f.VaultPrefix("orchard")
	_, err := f.CloneVaultData(ctx, f.ws, clone, nil)
	require.NoError(t, err)
	partial, cancel := context.WithCancel(ctx)
	n, err := f.MergeVaultData(partial, f.ws, dst, func(int64) { cancel() })
	cancel()
	require.ErrorIs(t, err, context.Canceled)
	require.EqualValues(t, 1, n)
	n, err = f.MergeVaultData(ctx, clone, dst, nil)
	require.NoError(t, err)
	require.EqualValues(t, 1, n)
	n, err = f.MergeVaultData(ctx, clone, dst, nil)
	require.NoError(t, err)
	require.Zero(t, n)
	f.clock.Advance(time.Hour)
	for _, key := range ids {
		require.NoError(t, f.TouchAccess(ctx, f.ws, key))
	}
	n, err = f.MergeVaultData(ctx, f.ws, dst, nil)
	require.NoError(t, err)
	require.Zero(t, n)
	for _, key := range ids {
		history, err := f.HistoryStore().Get(ctx, dst, key)
		require.NoError(t, err)
		require.NotEmpty(t, history)
		for _, entry := range history {
			require.Empty(t, entry.Note)
		}
	}
}

func TestMergeRetryAfterSourceRestore(t *testing.T) {
	f := open(t, t.TempDir())
	ctx, dst := t.Context(), f.VaultPrefix("orchard")
	first := f.write(t, "pear")
	f.clock.Advance(time.Hour)
	restored := f.write(t, "apple")
	f.clock.Advance(time.Hour)
	last := f.write(t, "plum")
	require.NoError(t, f.SoftDelete(ctx, f.ws, restored))
	partial, cancel := context.WithCancel(ctx)
	n, err := f.MergeVaultData(partial, f.ws, dst, func(copied int64) {
		if copied == 2 {
			cancel()
		}
	})
	cancel()
	require.ErrorIs(t, err, context.Canceled)
	require.EqualValues(t, 2, n)
	copied, err := f.GetEngram(ctx, dst, restored)
	require.NoError(t, err)
	require.Equal(t, storage.StateSoftDeleted, copied.State)

	require.NoError(t, f.Restore(ctx, f.ws, restored))
	checkRetry := func() {
		t.Helper()
		count, err := f.MergeVaultData(ctx, f.ws, dst, nil)
		assert.ErrorIs(t, err, v2.ErrConflict)
		assert.Zero(t, count)
		_, err = f.GetEngram(ctx, dst, last)
		require.ErrorIs(t, err, storage.ErrNotFound)
	}
	checkRetry()
	for _, vault := range [][8]byte{f.ws, dst} {
		_, err := f.DeleteEngram(ctx, vault, first)
		require.NoError(t, err)
	}
	checkRetry()
}

func TestImportRetryMissingUpsertKeyOrFirstRecord(t *testing.T) {
	f := open(t, t.TempDir())
	ctx, dst := t.Context(), f.VaultPrefix("orchard")
	first := f.write(t, "pear")
	f.clock.Advance(time.Hour)
	second := f.write(t, "apple")
	export := func() []byte {
		var buf bytes.Buffer
		_, err := f.ExportVaultData(ctx, f.ws, "sample", storage.ExportOpts{}, &buf)
		require.NoError(t, err)
		return buf.Bytes()
	}
	older := export()
	hash := sha256.Sum256([]byte("recipe"))
	batch := f.NewBatch()
	batch.RepointUpsertKey(f.ws, hash, second)
	require.NoError(t, batch.Commit())
	keyed := export()
	_, err := f.DeleteEngram(ctx, f.ws, first)
	require.NoError(t, err)
	withoutFirst := export()

	partial, cancel := context.WithCancel(ctx)
	defer cancel()
	importer := v2bridge.New(v2test.Publisher{Store: f.db, AfterCommit: func() {
		if f.GetVaultCount(ctx, dst) == 1 {
			cancel()
		}
	}}, f.clock)
	_, err = importer.ImportVaultData(partial, dst, "orchard", storage.ImportOpts{}, bytes.NewReader(keyed))
	require.ErrorIs(t, err, context.Canceled)
	require.EqualValues(t, 1, f.GetVaultCount(ctx, dst))
	_, err = f.GetEngram(ctx, dst, first)
	require.NoError(t, err)

	for _, changed := range [][]byte{older, withoutFirst} {
		_, err = f.ImportVaultData(ctx, dst, "orchard", storage.ImportOpts{}, bytes.NewReader(changed))
		require.ErrorIs(t, err, v2.ErrConflict)
		_, err = f.GetEngram(ctx, dst, second)
		require.ErrorIs(t, err, storage.ErrNotFound)
	}
	_, err = f.ImportVaultData(ctx, dst, "orchard", storage.ImportOpts{}, bytes.NewReader(keyed))
	require.NoError(t, err)
	owner, err := f.GetUpsertKey(ctx, dst, hash)
	require.NoError(t, err)
	require.Equal(t, second, owner)
}

func TestTransferUpsertOwner(t *testing.T) {
	f := open(t, t.TempDir())
	ctx, ws := t.Context(), f.ws
	in := v2.RememberInput{Concept: "fruit", Content: "plum", UpsertKey: "recipe"}
	hash := sha256.Sum256([]byte(in.UpsertKey))
	first, err := f.Remember(ctx, ws, in)
	require.NoError(t, err)
	f.clock.Advance(time.Hour)
	in.Content = "pear"
	head, err := f.Remember(ctx, ws, in)
	require.NoError(t, err)
	require.True(t, head.UpsertUpdated)

	for _, mode := range []string{"existing", "during"} {
		t.Run(mode, func(t *testing.T) {
			dst := f.VaultPrefix(mode)
			var winner storage.ULID
			claim := func() {
				got, err := f.Remember(ctx, dst, v2.RememberInput{Concept: "fruit", Content: "apple", UpsertKey: in.UpsertKey})
				require.NoError(t, err)
				winner = got.ID
			}
			if mode == "existing" {
				claim()
			}
			n, err := f.MergeVaultData(ctx, ws, dst, func(n int64) {
				if mode == "during" && n == 1 {
					claim()
				}
			})
			require.NoError(t, err)
			require.Equal(t, int64(2), n)
			owner, err := f.GetUpsertKey(ctx, dst, hash)
			require.NoError(t, err)
			require.Equal(t, winner, owner)
		})
	}

	_, err = f.DeleteEngram(ctx, ws, head.ID)
	require.NoError(t, err)
	var buf bytes.Buffer
	_, err = f.ExportVaultData(ctx, ws, "sample", storage.ExportOpts{}, &buf)
	require.NoError(t, err)
	dst := f.VaultPrefix("history")
	_, err = f.ImportVaultData(ctx, dst, "history", storage.ImportOpts{}, &buf)
	require.NoError(t, err)
	owner, err := f.GetUpsertKey(ctx, dst, hash)
	require.NoError(t, err)
	require.Zero(t, owner)
	v, err := f.Pin(ctx, dst)
	require.NoError(t, err)
	defer v.Close()
	h, found, err := v.Memories().GetHeader(first.ID)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, codec.OwnershipFormer, h.Ownership)
	require.Equal(t, hash, h.OwnerHash)
}

func TestArchiveUpsertMetadata(t *testing.T) {
	f := open(t, t.TempDir())
	ctx, ws := t.Context(), f.ws
	id, second := storage.ULID{1}, storage.ULID{2}
	at := time.Unix(0, f.clock.NowUnixNano())
	hash := sha256.Sum256([]byte("recipe"))
	key := keys.UpsertKeyKey(ws, hash)
	former := append(key, second[:]...)
	for _, tc := range []struct {
		name       string
		key, value []byte
	}{
		{"legacy", nil, nil},
		{"conflict", append(key, id[:]...), []byte{'f'}},
		{"two-owners", key, second[:]},
		{"bad-marker", former, []byte{'?'}},
		{"truncated", former[:len(former)-1], []byte{'f'}},
		{"unknown-owner", append(key, make([]byte, 16)...), []byte{'f'}},
		{"another-key", keys.UpsertKeyKey(ws, [32]byte{1}), id[:]},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			_, err := storage.WriteVaultArchive("sample", storage.ExportOpts{}, at, &buf, func(visit func([]byte, []byte) error) error {
				for _, owner := range []storage.ULID{id, second} {
					raw, err := storage.EncodeArchiveEngram(&storage.Engram{ID: owner, CreatedAt: at, Concept: "fruit", Content: "plum", State: storage.StateActive}, false)
					if err != nil {
						return err
					}
					if err := visit(keys.EngramKey(ws, owner), raw); err != nil {
						return err
					}
				}
				if err := visit(key, id[:]); err != nil {
					return err
				}
				if tc.key != nil {
					return visit(tc.key, tc.value)
				}
				return nil
			})
			require.NoError(t, err)
			dst := f.VaultPrefix(tc.name)
			_, err = f.ImportVaultData(ctx, dst, tc.name, storage.ImportOpts{}, &buf)
			if tc.key != nil {
				require.ErrorIs(t, err, v2.ErrInvalidRequest)
				_, _, exists := f.db.LookupVault(tc.name)
				require.False(t, exists)
				return
			}
			require.NoError(t, err)
			owner, err := f.GetUpsertKey(ctx, dst, hash)
			require.NoError(t, err)
			require.Equal(t, id, owner)
		})
	}
}

func TestArchiveContentOwner(t *testing.T) {
	f := open(t, t.TempDir())
	ctx, at := t.Context(), time.Unix(0, f.clock.NowUnixNano()).UTC()
	first, second := storage.ULID{1}, storage.ULID{2}
	key := keys.ContentHashKey(f.ws, storage.ContentHash("pear"))
	for _, tc := range []struct {
		name    string
		mode    storage.DedupMode
		values  [][]byte
		invalid bool
	}{
		{"legacy", storage.DedupUnspecified, [][]byte{second[:]}, false},
		{"marked", storage.DedupByContent, [][]byte{second[:]}, false},
		{"truncated", storage.DedupByContent, [][]byte{second[:15]}, true},
		{"conflict", storage.DedupByContent, [][]byte{first[:], second[:]}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			_, err := storage.WriteVaultArchive("sample", storage.ExportOpts{}, at, &buf, func(visit func([]byte, []byte) error) error {
				for _, id := range []storage.ULID{first, second} {
					e := &storage.Engram{ID: id, Concept: "fruit", Content: "pear", CreatedAt: at, State: storage.StateActive, DedupMode: tc.mode}
					raw, err := storage.EncodeArchiveEngram(e, false)
					if err != nil {
						return err
					}
					if err := visit(keys.EngramKey(f.ws, id), raw); err != nil {
						return err
					}
				}
				for _, value := range tc.values {
					if err := visit(key, value); err != nil {
						return err
					}
				}
				return nil
			})
			require.NoError(t, err)
			dst := f.VaultPrefix(tc.name)
			_, err = f.ImportVaultData(ctx, dst, tc.name, storage.ImportOpts{}, &buf)
			if tc.invalid {
				require.ErrorIs(t, err, v2.ErrInvalidRequest)
				_, _, exists := f.db.LookupVault(tc.name)
				require.False(t, exists)
				return
			}
			require.NoError(t, err)
			got, err := f.FindDuplicate(ctx, dst, storage.ContentMatch{Content: "pear"}, at)
			require.NoError(t, err)
			require.NotNil(t, got)
			require.Equal(t, second, got.ID)
		})
	}
}

func TestMergeSplitArchiveOwnersAfterRestart(t *testing.T) {
	dir := t.TempDir()
	f := open(t, dir)
	ctx := t.Context()
	at := time.Unix(0, f.clock.NowUnixNano()).UTC()
	native, public := storage.ULID{1}, storage.ULID{2}
	window := v2.PublicContentKey("pear", 0, false, 0, false)
	var buf bytes.Buffer
	_, err := storage.WriteVaultArchive("sample", storage.ExportOpts{}, at, &buf, func(visit func([]byte, []byte) error) error {
		for _, key := range []storage.ULID{native, public} {
			e := &storage.Engram{ID: key, Concept: "fruit", Content: "pear", CreatedAt: at, State: storage.StateActive, DedupMode: storage.DedupByContent}
			raw, err := storage.EncodeArchiveEngram(e, false)
			if err != nil {
				return err
			}
			if err := visit(keys.EngramKey(f.ws, key), raw); err != nil {
				return err
			}
		}
		for hash, key := range map[[32]byte]storage.ULID{
			storage.ContentHash("pear"):          native,
			window:                               public,
			v2.NativeContentKey("fruit", window): native,
		} {
			if err := visit(keys.ContentHashKey(f.ws, hash), key[:]); err != nil {
				return err
			}
		}
		return nil
	})
	require.NoError(t, err)
	_, err = f.ImportVaultData(ctx, f.ws, "sample", storage.ImportOpts{}, &buf)
	require.NoError(t, err)
	dst := f.VaultPrefix("orchard")
	partial, cancel := context.WithCancel(ctx)
	copied, err := f.MergeVaultData(partial, f.ws, dst, func(int64) { cancel() })
	cancel()
	require.ErrorIs(t, err, context.Canceled)
	require.EqualValues(t, 1, copied)
	require.NoError(t, f.Close())
	f = open(t, dir)
	dst = f.VaultPrefix("orchard")
	copied, err = f.MergeVaultData(ctx, f.ws, dst, nil)
	require.NoError(t, err)
	require.EqualValues(t, 1, copied)
	got, err := f.FindDuplicate(ctx, dst, storage.ContentMatch{Content: "pear"}, at)
	require.NoError(t, err)
	require.NotNil(t, got)
	require.Equal(t, public, got.ID)
	key, err := f.WriteEngram(ctx, dst, &storage.Engram{Concept: "fruit", Content: "pear", DedupMode: storage.DedupByContent})
	require.NoError(t, err)
	require.Equal(t, native, key)
}

func TestTransferMinimalSpace(t *testing.T) {
	f := open(t, t.TempDir())
	ctx, ws := t.Context(), f.ws
	spec := codec.SpaceSpec{Provider: "local", Model: "primary", Dim: 2}
	reg, err := f.RegisterSpace(ctx, ws, spec)
	require.NoError(t, err)
	require.NoError(t, f.SetActiveSpacePtr(ctx, ws, codec.ActiveSpacePtr{HasServing: true, ServingSpaceID: reg.SpaceID, Epoch: 1}, 0))
	key := f.write(t, "fruit", 1, 0)
	var buf bytes.Buffer
	_, err = f.ExportVaultData(ctx, ws, "sample", storage.ExportOpts{}, &buf)
	require.NoError(t, err)
	dst := f.VaultPrefix("copy")
	_, err = f.ImportVaultData(ctx, dst, "copy", storage.ImportOpts{}, &buf)
	require.NoError(t, err)
	_, ok, err := f.GetVector(ctx, dst, reg.SpaceID, key)
	require.NoError(t, err)
	require.True(t, ok)
	f.check(t)
}

func TestTransferContentHistory(t *testing.T) {
	f := open(t, t.TempDir())
	ctx, ws := t.Context(), f.ws
	at := time.Unix(0, f.clock.NowUnixNano()).UTC()
	old, successor, fresh := storage.ULID{3}, storage.ULID{1}, storage.ULID{2}
	content := storage.Engram{ID: old, Concept: "fruit", Content: "pear", DedupMode: storage.DedupByContent}
	_, err := f.WriteEngram(ctx, ws, &content)
	require.NoError(t, err)
	revision := storage.Engram{ID: successor, Concept: "fruit", Content: "plum", CreatedAt: at, ValidFrom: at,
		Associations: []storage.Association{{TargetID: old, RelType: storage.RelSupersedes, Weight: 1}}}
	b := f.NewBatch()
	require.NoError(t, b.WriteKeyedEngram(ctx, ws, &revision, "recipe", storage.ULID{}))
	require.NoError(t, b.Commit())
	content.ID = fresh
	got, err := f.WriteEngram(ctx, ws, &content)
	require.NoError(t, err)
	require.Equal(t, fresh, got)

	f.clock.Advance(time.Hour)
	now := time.Unix(0, f.clock.NowUnixNano()).UTC()
	evolved := storage.Engram{ID: storage.ULID{4}, Concept: "fruit", Content: "apple", CreatedAt: now, ValidFrom: now, DedupMode: storage.DedupByContent}
	b = f.NewBatch()
	require.NoError(t, b.WriteEngramOp(ctx, ws, &evolved, "evolve"))
	require.NoError(t, b.WriteAssociation(ctx, ws, evolved.ID, successor, &storage.Association{RelType: storage.RelSupersedes, Weight: 1}))
	require.NoError(t, b.SupersedeEngram(ctx, ws, successor, now))
	require.NoError(t, b.Commit())

	for _, mode := range []string{"clone", "import"} {
		t.Run(mode, func(t *testing.T) {
			dst := f.VaultPrefix(mode)
			var err error
			if mode == "clone" {
				_, err = f.CloneVaultData(ctx, ws, dst, nil)
			} else {
				var buf bytes.Buffer
				_, err = f.ExportVaultData(ctx, ws, "sample", storage.ExportOpts{}, &buf)
				require.NoError(t, err)
				_, err = f.ImportVaultData(ctx, dst, mode, storage.ImportOpts{}, &buf)
			}
			require.NoError(t, err)
			require.EqualValues(t, 4, f.GetVaultCount(ctx, dst))
			prev, err := f.GetEngram(ctx, dst, old)
			require.NoError(t, err)
			require.Equal(t, storage.DedupByContent, prev.DedupMode)
			require.Zero(t, prev.ValidFrom)
			require.Zero(t, prev.ValidUntil)
			keyed, err := f.GetEngram(ctx, dst, successor)
			require.NoError(t, err)
			require.Equal(t, at, keyed.ValidFrom)
			successors, err := f.SupersedersOf(ctx, dst, old)
			require.NoError(t, err)
			require.Equal(t, []storage.ULID{successor}, successors)
			for _, want := range []storage.Engram{content, evolved} {
				id, err := f.WriteEngram(ctx, dst, &storage.Engram{Concept: want.Concept, Content: want.Content, DedupMode: storage.DedupByContent})
				require.NoError(t, err)
				require.Equal(t, want.ID, id)
			}
		})
	}
}

func TestMergeRejectsConcurrentSupersederOnRetry(t *testing.T) {
	f := open(t, t.TempDir())
	ctx, ws, dst := t.Context(), f.ws, f.VaultPrefix("merge")
	old := f.write(t, "fruit")
	f.clock.Advance(time.Hour)
	replace := func(vault [8]byte, key string) storage.ULID {
		e := &storage.Engram{Concept: "fruit", Content: key,
			Associations: []storage.Association{{TargetID: old, RelType: storage.RelSupersedes, Weight: 1}}}
		b := f.NewBatch()
		require.NoError(t, b.WriteKeyedEngram(ctx, vault, e, key, storage.ULID{}))
		require.NoError(t, b.Commit())
		return e.ID
	}
	rival := replace(ws, "pear")
	var winner storage.ULID
	for range 2 {
		_, err := f.MergeVaultData(ctx, ws, dst, func(n int64) {
			if n == 1 {
				winner = replace(dst, "plum")
			}
		})
		require.ErrorIs(t, err, lineage.ErrEvolveTargetSuperseded)
		_, err = f.GetEngram(ctx, dst, rival)
		require.ErrorIs(t, err, storage.ErrNotFound)
		got, err := f.SupersedersOf(ctx, dst, old)
		require.NoError(t, err)
		require.Equal(t, []storage.ULID{winner}, got)
	}
}

func checkTransferLink(t *testing.T, s *v2bridge.Store, dst [8]byte, from, to storage.ULID, weight float32, ordinal int32) {
	t.Helper()
	got, err := s.GetAssocWeight(t.Context(), dst, from, to)
	require.NoError(t, err)
	assert.Equal(t, weight, got, "%s to %s", from, to)
	value, ok, err := s.ReadOrdinal(t.Context(), dst, from, to)
	require.NoError(t, err)
	if assert.True(t, ok, "missing position from %s to %s", from, to) {
		assert.Equal(t, ordinal, value)
	}
}

func TestTransferRetryLinks(t *testing.T) {
	f := open(t, t.TempDir())
	ctx, ws := t.Context(), f.ws
	a, x, b, c := storage.ULID{1}, storage.ULID{2}, storage.ULID{3}, storage.ULID{4}
	for _, key := range []storage.ULID{a, x} {
		_, err := f.WriteEngram(ctx, ws, &storage.Engram{ID: key, Concept: "fruit", Content: key.String()})
		require.NoError(t, err)
	}
	replace := func(vault [8]byte, key storage.ULID, name string) {
		t.Helper()
		e := &storage.Engram{ID: key, Concept: "fruit", Content: name,
			Associations: []storage.Association{{TargetID: a, RelType: storage.RelSupersedes, Weight: 1}}}
		batch := f.NewBatch()
		require.NoError(t, batch.WriteKeyedEngram(ctx, vault, e, name, storage.ULID{}))
		require.NoError(t, batch.Commit())
	}
	replace(ws, b, "pear")
	link := func(vault [8]byte, from, to storage.ULID, weight float32, ordinal int32) {
		t.Helper()
		require.NoError(t, f.WriteAssociation(ctx, vault, from, to, &storage.Association{RelType: storage.RelSupports, Weight: weight}))
		require.NoError(t, f.WriteOrdinal(ctx, vault, from, to, ordinal))
	}
	link(ws, x, a, .8, 1)
	link(ws, a, x, .7, 2)
	link(ws, x, b, .6, 3)
	link(ws, b, x, .5, 4)
	require.NoError(t, f.WriteOrdinal(ctx, ws, a, b, 5))
	require.NoError(t, f.WriteOrdinal(ctx, ws, x, storage.ULID{9}, 6))
	var archive bytes.Buffer
	_, err := f.ExportVaultData(ctx, ws, "sample", storage.ExportOpts{}, &archive)
	require.NoError(t, err)
	hash := sha256.Sum256([]byte("pear"))
	for _, mode := range []string{"merge", "import", "cancel", "independent"} {
		t.Run(mode, func(t *testing.T) {
			dst := f.VaultPrefix(mode)
			_, err := f.WriteEngram(ctx, dst, &storage.Engram{ID: a, Concept: "fruit", Content: "apple"})
			require.NoError(t, err)
			transfer := func() (int64, error) {
				if mode == "import" {
					result, err := f.ImportVaultData(ctx, dst, mode, storage.ImportOpts{}, bytes.NewReader(archive.Bytes()))
					require.NotNil(t, result)
					return result.EngramCount, err
				}
				return f.MergeVaultData(ctx, ws, dst, nil)
			}
			if mode == "cancel" || mode == "independent" {
				work, cancel := context.WithCancel(ctx)
				defer cancel()
				n, err := f.MergeVaultData(work, ws, dst, func(int64) { cancel() })
				require.ErrorIs(t, err, context.Canceled)
				require.EqualValues(t, 1, n)
			} else {
				replace(dst, c, "plum")
				n, err := transfer()
				require.ErrorIs(t, err, lineage.ErrEvolveTargetSuperseded)
				require.EqualValues(t, 1, n)
				_, err = f.DeleteEngram(ctx, dst, c)
				require.NoError(t, err)
			}
			_, err = f.GetEngram(ctx, dst, b)
			require.ErrorIs(t, err, storage.ErrNotFound)
			owner, err := f.GetUpsertKey(ctx, dst, hash)
			require.NoError(t, err)
			require.Zero(t, owner)
			checkTransferLink(t, f.Store, dst, x, a, .8, 1)
			checkTransferLink(t, f.Store, dst, a, x, .7, 2)
			_, ok, err := f.ReadOrdinal(ctx, dst, x, b)
			require.NoError(t, err)
			require.False(t, ok)
			link(dst, a, x, .3, 8)
			if mode == "independent" {
				require.NoError(t, f.DeleteAssociation(ctx, dst, v2.AssociationKey{Src: x, Dst: a, RelType: codec.RelSupports}))
				require.NoError(t, f.DeleteOrdinal(ctx, dst, x, a))
				replace(dst, b, "pear")
			}
			n, err := transfer()
			require.NoError(t, err)
			if mode == "independent" {
				require.Zero(t, n)
				weight, err := f.GetAssocWeight(ctx, dst, x, a)
				require.NoError(t, err)
				assert.Zero(t, weight)
				_, found, err := f.ReadOrdinal(ctx, dst, x, a)
				require.NoError(t, err)
				assert.False(t, found)
			} else {
				require.EqualValues(t, 1, n)
				checkTransferLink(t, f.Store, dst, x, a, .8, 1)
			}
			checkTransferLink(t, f.Store, dst, a, x, .3, 8)
			checkTransferLink(t, f.Store, dst, x, b, .6, 3)
			checkTransferLink(t, f.Store, dst, b, x, .5, 4)
			value, ok, err := f.ReadOrdinal(ctx, dst, a, b)
			require.NoError(t, err)
			require.True(t, ok)
			require.EqualValues(t, 5, value)
			_, ok, err = f.ReadOrdinal(ctx, dst, x, storage.ULID{9})
			require.NoError(t, err)
			require.False(t, ok)
			owner, err = f.GetUpsertKey(ctx, dst, hash)
			require.NoError(t, err)
			require.Equal(t, b, owner)
		})
	}
}

func TestTransferResetValidity(t *testing.T) {
	f := open(t, t.TempDir())
	ctx, ws := t.Context(), f.ws
	created := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	until := created.AddDate(1, 0, 0)
	start := created.AddDate(0, 1, 0)
	implicit, err := f.WriteEngram(ctx, ws, &storage.Engram{Concept: "fruit", Content: "apple", CreatedAt: created, ValidUntil: until, DedupMode: storage.DedupByContent})
	require.NoError(t, err)
	explicit, err := f.WriteEngram(ctx, ws, &storage.Engram{Concept: "fruit", Content: "pear", CreatedAt: created, ValidFrom: start, ValidUntil: until})
	require.NoError(t, err)
	now := time.Unix(0, f.clock.NowUnixNano()).UTC()
	boundary, err := f.WriteEngram(ctx, ws, &storage.Engram{Concept: "fruit", Content: "plum", CreatedAt: created, ValidUntil: now})
	require.NoError(t, err)
	var live []storage.ULID
	for _, end := range []time.Time{{}, now.Add(time.Nanosecond)} {
		key, err := f.WriteEngram(ctx, ws, &storage.Engram{Concept: "fruit", Content: end.String(), CreatedAt: created, ValidUntil: end, DedupMode: storage.DedupByContent})
		require.NoError(t, err)
		live = append(live, key)
	}
	for _, mode := range []string{"export", "import", "ordinary"} {
		t.Run(mode, func(t *testing.T) {
			var archive bytes.Buffer
			_, err := f.ExportVaultData(ctx, ws, "sample", storage.ExportOpts{ResetMetadata: mode == "export"}, &archive)
			require.NoError(t, err)
			dst := f.VaultPrefix(mode)
			_, err = f.ImportVaultData(ctx, dst, mode, storage.ImportOpts{ResetMetadata: mode == "import"}, &archive)
			require.NoError(t, err)
			got, err := f.GetEngram(ctx, dst, implicit)
			require.NoError(t, err)
			if mode == "ordinary" {
				assert.Equal(t, created, got.CreatedAt)
				assert.Zero(t, got.ValidFrom)
			} else {
				assert.Equal(t, now, got.CreatedAt)
			}
			assert.Equal(t, created, got.EffectiveValidFrom())
			assert.True(t, got.ValidAt(created))
			assert.Equal(t, until, got.ValidUntil)
			assert.False(t, got.ValidAt(until))
			got, err = f.GetEngram(ctx, dst, explicit)
			require.NoError(t, err)
			assert.Equal(t, start, got.ValidFrom)
			got, err = f.GetEngram(ctx, dst, boundary)
			require.NoError(t, err)
			assert.Equal(t, created, got.EffectiveValidFrom())
			assert.False(t, got.ValidAt(now))
			for _, key := range live {
				got, err = f.GetEngram(ctx, dst, key)
				require.NoError(t, err)
				if mode == "ordinary" {
					assert.Equal(t, created, got.CreatedAt)
					assert.Zero(t, got.ValidFrom)
				} else {
					assert.Equal(t, now, got.CreatedAt)
				}
				assert.Equal(t, created, got.EffectiveValidFrom())
				assert.True(t, got.ValidAt(created))
				assert.True(t, got.ValidAt(now))
				match := storage.ContentMatch{Content: got.Content, ValidUntil: got.ValidUntil}
				repeated, err := f.FindDuplicate(ctx, dst, match, now)
				require.NoError(t, err)
				require.NotNil(t, repeated)
				assert.Equal(t, key, repeated.ID)
			}
		})
	}
}

func TestResetThenCopyPreservesContentWindows(t *testing.T) {
	f := open(t, t.TempDir())
	ctx := t.Context()
	start := time.Unix(0, f.clock.NowUnixNano()).UTC()
	write := func(ws [8]byte, from time.Time) storage.ULID {
		t.Helper()
		key, err := f.WriteEngram(ctx, ws, &storage.Engram{
			Concept: "fruit", Content: "apple", ValidFrom: from, DedupMode: storage.DedupByContent,
			Embedding: []float32{1, 0}, CallerVector: true,
		})
		require.NoError(t, err)
		return key
	}
	implicit, explicit := write(f.ws, time.Time{}), write(f.ws, start)
	require.NotEqual(t, implicit, explicit)
	copyArchive := func(src, dst string, reset bool) [8]byte {
		t.Helper()
		var archive bytes.Buffer
		_, err := f.ExportVaultData(ctx, f.VaultPrefix(src), src, storage.ExportOpts{}, &archive)
		require.NoError(t, err)
		ws := f.VaultPrefix(dst)
		_, err = f.ImportVaultData(ctx, ws, dst, storage.ImportOpts{ResetMetadata: reset}, &archive)
		require.NoError(t, err)
		return ws
	}
	f.clock.Advance(time.Hour)
	reset := copyArchive("sample", "reset", true)
	f.clock.Advance(-time.Minute)
	require.NoError(t, f.TouchAccess(ctx, reset, implicit))
	dst := copyArchive("reset", "second", false)
	for _, key := range []storage.ULID{implicit, explicit} {
		got, err := f.GetEngram(ctx, dst, key)
		require.NoError(t, err)
		assert.Equal(t, start.Add(time.Hour), got.CreatedAt)
		assert.True(t, got.ValidAt(start))
		assert.False(t, got.ValidAt(start.Add(-time.Nanosecond)))
	}
	assert.Equal(t, implicit, write(dst, time.Time{}))
	assert.Equal(t, explicit, write(dst, start))
	var eligible []storage.ULID
	require.NoError(t, f.ScanDedupEngrams(ctx, dst, func(e *storage.Engram) error {
		if len(e.Embedding) != 0 {
			eligible = append(eligible, e.ID)
		}
		return nil
	}))
	assert.Equal(t, []storage.ULID{implicit}, eligible)
}

func TestTransferInterruptedHub(t *testing.T) {
	ctx := t.Context()
	clock := policy.NewManualClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC).UnixNano())
	db := v2test.Open(t, v2.Options{FS: vfs.NewMem(), Clock: clock, MaxSingleCommandBytes: 4096})
	var afterCommit func()
	s := v2bridge.New(v2test.Publisher{Store: db, AfterCommit: func() {
		if afterCommit != nil {
			afterCommit()
		}
	}}, clock)
	defer s.Close()
	interrupt := func(t *testing.T, run func(context.Context) error, ready func() bool) {
		t.Helper()
		work, cancel := context.WithCancel(ctx)
		defer cancel()
		afterCommit = func() {
			if ready() {
				cancel()
			}
		}
		defer func() { afterCommit = nil }()
		require.ErrorIs(t, run(work), context.Canceled)
	}
	src := s.VaultPrefix("sample")
	hub, old := storage.ULID{99}, storage.ULID{1}
	const count = 48
	write := func(t *testing.T, ws [8]byte, key storage.ULID) {
		t.Helper()
		_, err := s.WriteEngram(ctx, ws, &storage.Engram{ID: key, Concept: "fruit", Content: key.String()})
		require.NoError(t, err)
	}
	for i := range count {
		write(t, src, storage.ULID{byte(i + 1)})
	}
	b := s.NewBatch()
	require.NoError(t, b.WriteKeyedEngram(ctx, src, &storage.Engram{ID: hub, Concept: "fruit", Content: "basket",
		Associations: []storage.Association{{TargetID: old, RelType: storage.RelSupersedes, Weight: 1}}}, "basket", storage.ULID{}))
	require.NoError(t, b.Commit())
	hash := sha256.Sum256([]byte("basket"))
	for i := range count {
		key := storage.ULID{byte(i + 1)}
		link := &storage.Association{RelType: storage.RelSupports, Weight: .7}
		require.NoError(t, s.WriteAssociation(ctx, src, hub, key, link))
		require.NoError(t, s.WriteAssociation(ctx, src, key, hub, link))
		require.NoError(t, s.WriteOrdinal(ctx, src, hub, key, int32(i+1)))
	}
	for _, mode := range []string{"merge", "partial-edges", "import"} {
		t.Run(mode, func(t *testing.T) {
			dst := s.VaultPrefix(mode)
			importArchive := func(ctx context.Context) error {
				var archive bytes.Buffer
				_, err := s.ExportVaultData(ctx, src, "sample", storage.ExportOpts{}, &archive)
				require.NoError(t, err)
				_, err = s.ImportVaultData(ctx, dst, mode, storage.ImportOpts{}, &archive)
				return err
			}
			transfer := func(ctx context.Context) error {
				if mode == "import" {
					return importArchive(ctx)
				}
				_, err := s.MergeVaultData(ctx, src, dst, nil)
				return err
			}
			interrupt(t, transfer, func() bool {
				if s.GetVaultCount(ctx, dst) != count+1 {
					return false
				}
				if mode == "partial-edges" {
					rows, err := s.GetReverseAssociations(ctx, dst, hub, 0)
					require.NoError(t, err)
					if len(rows) == 0 {
						return false
					}
					require.Less(t, len(rows), count)
				}
				if mode == "import" {
					rows, err := s.ListChildOrdinals(ctx, dst, hub)
					require.NoError(t, err)
					if len(rows) == 0 {
						return false
					}
					require.Less(t, len(rows), count)
				}
				return true
			})
			owner, err := s.GetUpsertKey(ctx, dst, hash)
			require.NoError(t, err)
			require.Equal(t, hub, owner)
			heads, err := s.SupersedersOf(ctx, dst, old)
			require.NoError(t, err)
			require.Equal(t, []storage.ULID{hub}, heads)
			clock.Advance(-time.Hour)
			require.NoError(t, s.TouchAccess(ctx, dst, hub))
			if mode == "import" {
				require.NoError(t, s.WriteOrdinal(ctx, src, hub, old, 99))
			}
			require.ErrorIs(t, importArchive(ctx), v2.ErrConflict)
			require.NoError(t, s.WriteOrdinal(ctx, src, hub, old, 1))
			edited := storage.ULID{2}
			require.NoError(t, s.WriteAssociation(ctx, dst, hub, edited, &storage.Association{RelType: storage.RelSupports, Weight: .3}))
			require.NoError(t, s.WriteOrdinal(ctx, dst, hub, edited, 100))
			deleteDelivered := func() {
				t.Helper()
				weight, err := s.GetAssocWeight(ctx, dst, old, hub)
				require.NoError(t, err)
				require.Equal(t, float32(.7), weight)
				require.NoError(t, s.DeleteAssociation(ctx, dst, v2.AssociationKey{Src: old, Dst: hub, RelType: codec.RelSupports}))
				if mode != "partial-edges" {
					_, found, err := s.ReadOrdinal(ctx, dst, hub, old)
					require.NoError(t, err)
					require.True(t, found)
					require.NoError(t, s.DeleteOrdinal(ctx, dst, hub, old))
				}
			}
			if mode == "merge" {
				completed := false
				stale := v2test.BeforeBatch(ctx, func() {
					if completed {
						return
					}
					require.NoError(t, transfer(ctx))
					completed = true
					deleteDelivered()
				})
				require.ErrorIs(t, transfer(stale), v2.ErrConflict)
			} else {
				deleteDelivered()
			}
			require.NoError(t, transfer(ctx))
			incoming, err := s.GetReverseAssociations(ctx, dst, hub, 0)
			require.NoError(t, err)
			assert.Len(t, incoming, count-1)
			removed, err := s.GetAssocWeight(ctx, dst, old, hub)
			require.NoError(t, err)
			assert.Zero(t, removed)
			outgoing, err := s.GetAssociations(ctx, dst, []storage.ULID{hub}, 0)
			require.NoError(t, err)
			require.Len(t, outgoing[hub], count+1)
			positions, err := s.ListChildOrdinals(ctx, dst, hub)
			require.NoError(t, err)
			wantPositions := count - 1
			if mode == "partial-edges" {
				wantPositions = count
			}
			require.Len(t, positions, wantPositions)
			require.Equal(t, edited, positions[wantPositions-1].ChildID)
			require.EqualValues(t, 100, positions[wantPositions-1].Ordinal)
			weight, err := s.GetAssocWeight(ctx, dst, hub, edited)
			require.NoError(t, err)
			require.Equal(t, float32(.3), weight)
			require.NoError(t, s.DeleteOrdinal(ctx, dst, hub, edited))
			require.NoError(t, transfer(ctx))
			_, found, err := s.ReadOrdinal(ctx, dst, hub, edited)
			require.NoError(t, err)
			require.False(t, found)
		})
	}
	peer := storage.ULID{100}
	write(t, src, peer)
	require.NoError(t, s.WriteAssociation(ctx, src, peer, hub, &storage.Association{RelType: storage.RelSupports, Weight: .6}))
	require.NoError(t, s.WriteAssociation(ctx, src, hub, peer, &storage.Association{RelType: storage.RelSupports, Weight: .4}))
	require.NoError(t, s.WriteOrdinal(ctx, src, hub, peer, 50))
	require.NoError(t, s.WriteOrdinal(ctx, src, peer, hub, 51))
	seed := func(t *testing.T, name string) [8]byte {
		t.Helper()
		dst := s.VaultPrefix(name)
		for i := range count {
			write(t, dst, storage.ULID{byte(i + 1)})
		}
		return dst
	}
	t.Run("later peer arrives independently", func(t *testing.T) {
		dst := seed(t, "late")
		work, cancel := context.WithCancel(ctx)
		defer cancel()
		afterCommit = cancel
		_, err := s.MergeVaultData(work, src, dst, nil)
		afterCommit = nil
		require.ErrorIs(t, err, context.Canceled)
		var archive bytes.Buffer
		_, err = s.ExportVaultData(ctx, src, "another", storage.ExportOpts{}, &archive)
		require.NoError(t, err)
		_, err = s.ImportVaultData(ctx, dst, "late", storage.ImportOpts{}, &archive)
		require.ErrorIs(t, err, v2.ErrConflict)
		require.EqualValues(t, count+1, s.GetVaultCount(ctx, dst))
		require.NoError(t, s.WriteOrdinal(ctx, src, hub, peer, 51))
		_, err = s.MergeVaultData(ctx, src, dst, nil)
		require.ErrorIs(t, err, v2.ErrConflict)
		require.NoError(t, s.WriteOrdinal(ctx, src, hub, peer, 50))
		inserted := false
		stale := v2test.BeforeBatch(ctx, func() {
			if !inserted {
				inserted = true
				write(t, dst, peer)
			}
		})
		_, err = s.MergeVaultData(stale, src, dst, nil)
		require.ErrorIs(t, err, v2.ErrConflict)
		n, err := s.MergeVaultData(ctx, src, dst, nil)
		require.NoError(t, err)
		require.Zero(t, n)
		weight, err := s.GetAssocWeight(ctx, dst, peer, hub)
		require.NoError(t, err)
		require.Equal(t, float32(.6), weight)
		ordinal, found, err := s.ReadOrdinal(ctx, dst, hub, peer)
		require.NoError(t, err)
		require.True(t, found)
		require.EqualValues(t, 50, ordinal)
		history, err := s.HistoryStore().Get(ctx, dst, hub)
		require.NoError(t, err)
		require.NotEmpty(t, history)
		for _, entry := range history {
			require.Empty(t, entry.Note)
		}
	})
	other := s.VaultPrefix("other")
	write(t, other, peer)
	for i := range count {
		key := storage.ULID{byte(i + 1)}
		write(t, other, key)
		require.NoError(t, s.WriteAssociation(ctx, other, peer, key, &storage.Association{RelType: storage.RelSupports, Weight: .8}))
		require.NoError(t, s.WriteOrdinal(ctx, other, peer, key, int32(i+1)))
	}
	const outside = 160
	child := func(i int) storage.ULID { return storage.ULID{101, byte(i)} }
	for i := 0; i <= outside; i++ {
		require.NoError(t, s.WriteOrdinal(ctx, src, hub, child(i), int32(100+i)))
	}
	for _, mode := range []string{"merge", "import"} {
		transfer := func(t *testing.T, name, source string) func(context.Context) error {
			t.Helper()
			from, dst := s.VaultPrefix(source), s.VaultPrefix(name)
			if mode == "merge" {
				return func(ctx context.Context) error {
					_, err := s.MergeVaultData(ctx, from, dst, nil)
					return err
				}
			}
			var archive bytes.Buffer
			_, err := s.ExportVaultData(ctx, from, source, storage.ExportOpts{}, &archive)
			require.NoError(t, err)
			return func(ctx context.Context) error {
				_, err := s.ImportVaultData(ctx, dst, name, storage.ImportOpts{}, bytes.NewReader(archive.Bytes()))
				return err
			}
		}
		for _, scenario := range []string{"completed", "overlapping"} {
			t.Run(mode+"/"+scenario, func(t *testing.T) {
				name := mode + "-" + scenario
				dst := seed(t, name)
				run := transfer(t, name, "sample")
				if scenario == "completed" {
					interrupt(t, run, func() bool {
						rows, err := s.ListChildOrdinals(ctx, dst, hub)
						require.NoError(t, err)
						return len(rows) == count
					})
					write(t, dst, peer)
				} else {
					interrupt(t, run, func() bool { return s.GetVaultCount(ctx, dst) == count+1 })
					second := transfer(t, name, "other")
					interrupt(t, second, func() bool { return s.GetVaultCount(ctx, dst) == count+2 })
					for _, parent := range []storage.ULID{hub, peer} {
						rows, err := s.ListChildOrdinals(ctx, dst, parent)
						require.NoError(t, err)
						require.Less(t, len(rows), count)
					}
					if err := run(ctx); err != nil {
						require.ErrorIs(t, err, v2.ErrConflict)
					}
					require.NoError(t, second(ctx))
					checkTransferLink(t, s, dst, peer, old, .8, 1)
				}
				require.NoError(t, run(ctx))
				checkTransferLink(t, s, dst, hub, storage.ULID{count}, .7, count)
				checkTransferLink(t, s, dst, hub, peer, .4, 50)
				checkTransferLink(t, s, dst, peer, hub, .6, 51)
			})
		}
		t.Run(mode+"/deleted outside child", func(t *testing.T) {
			name := mode + "-outside"
			dst := seed(t, name)
			write(t, dst, peer)
			run := transfer(t, name, "sample")
			interrupt(t, run, func() bool { return s.GetVaultCount(ctx, dst) == count+2 })
			for i := range outside {
				write(t, dst, child(i))
			}
			interrupt(t, run, func() bool {
				_, found, err := s.ReadOrdinal(ctx, dst, hub, child(0))
				require.NoError(t, err)
				return found
			})
			_, found, err := s.ReadOrdinal(ctx, dst, hub, child(outside-1))
			require.NoError(t, err)
			require.False(t, found)
			_, err = s.DeleteEngram(ctx, dst, child(0))
			require.NoError(t, err)
			require.NoError(t, run(ctx))
			_, err = s.GetEngram(ctx, dst, child(0))
			require.ErrorIs(t, err, storage.ErrNotFound)
			rows, err := s.ListChildOrdinals(ctx, dst, hub)
			require.NoError(t, err)
			positions := make(map[storage.ULID]int32)
			for _, row := range rows {
				positions[row.ChildID] = row.Ordinal
			}
			assert.NotContains(t, positions, child(0))
			assert.NotContains(t, positions, child(outside))
			for i := 1; i < outside; i++ {
				assert.EqualValues(t, 100+i, positions[child(i)], "outside child %d", i)
			}
		})
	}
}
