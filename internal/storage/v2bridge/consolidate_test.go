package v2bridge_test

import (
	"context"
	"testing"
	"time"

	"github.com/scrypster/muninndb/internal/storage"
	"github.com/scrypster/muninndb/internal/v2/codec"
	"github.com/scrypster/muninndb/internal/v2/lineage"
	"github.com/stretchr/testify/require"
)

func TestCommitConsolidation(t *testing.T) {
	f := open(t, t.TempDir())
	ctx, ws := t.Context(), f.ws
	a, b := f.write(t, "pear"), f.write(t, "plum")
	f.clock.Advance(time.Hour)
	at := time.Unix(0, f.clock.NowUnixNano())
	commit := func(change func(context.CancelFunc), want error) *storage.Engram {
		t.Helper()
		c, cancel := context.WithCancel(ctx)
		defer cancel()
		c, snap, err := f.ReadSnapshot(c, ws)
		require.NoError(t, err)
		defer snap.Close()
		merged := &storage.Engram{Concept: "orchard", Content: "stone fruit"}
		if change != nil {
			change(cancel)
		}
		err = f.CommitConsolidation(c, ws, []storage.ULID{a, b}, merged, at)
		require.ErrorIs(t, err, want)
		if want != nil {
			stats, err := f.VaultStats(ctx, ws)
			require.NoError(t, err)
			require.EqualValues(t, 2, stats.Total)
			require.Zero(t, stats.Retired)
			_, err = f.GetEngram(ctx, ws, merged.ID)
			require.ErrorIs(t, err, storage.ErrNotFound)
			next, err := f.SupersedersOf(ctx, ws, a)
			require.NoError(t, err)
			require.Empty(t, next)
		}
		return merged
	}
	commit(func(cancel context.CancelFunc) { cancel() }, context.Canceled)
	commit(func(context.CancelFunc) {
		require.NoError(t, f.UpdateTrust(ctx, ws, b, storage.TrustUntrusted))
	}, storage.ErrConflict)
	require.NoError(t, f.UpdateTrust(ctx, ws, b, storage.TrustInferred))
	merged := commit(nil, nil)
	provenance, err := f.ListProvenance(ctx, ws, merged.ID)
	require.NoError(t, err)
	require.Len(t, provenance, 1)
	require.Equal(t, "create", provenance[0].Event)
	v, err := f.Pin(ctx, ws)
	require.NoError(t, err)
	decls := v.Lineage().(lineage.StoreReader)
	for _, src := range []storage.ULID{a, b} {
		decl, ok, err := decls.GetSupersedeDecl(src, merged.ID)
		require.NoError(t, err)
		require.True(t, ok)
		require.Equal(t, codec.SupersedeKindConsolidate, decl.Kind)
		require.Equal(t, at.UnixNano(), decl.DeclaredAtNs)
	}
	require.NoError(t, v.Close())
	f.check(t)
}
