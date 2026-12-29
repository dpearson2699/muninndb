package storage

import (
	"strings"
	"testing"

	"github.com/scrypster/muninndb/internal/v2/codec"
	"github.com/scrypster/muninndb/internal/v2/prefix"
	"github.com/stretchr/testify/require"
)

func TestSpaceTransitionAtomicity(t *testing.T) {
	ctx := t.Context()
	e := newTestEnv(t)
	spec := codec.SpaceSpec{Provider: "local", Model: "sample", Dim: 2}
	space := spec.SpaceID()
	ptr := codec.ActiveSpacePtr{Epoch: 1, HasDesired: true, DesiredSpaceID: space}
	change, err := PrepareSetActiveSpacePtr(ptr, 0)
	require.NoError(t, err)
	register, err := PrepareRegisterSpace(spec)
	require.NoError(t, err)
	cursor, err := PrepareSetSpaceTransitionCursor(space, &SpaceTransitionCursor{After: "first"})
	require.NoError(t, err)
	rejected, err := PrepareSpaceUpdate(cursor, change)
	require.NoError(t, err)
	_, err = e.store.Submit(ctx, e.full, rejected)
	require.ErrorIs(t, err, ErrNotFound)
	before, err := e.store.Pin(ctx, e.read)
	require.NoError(t, err)
	defer before.Close()
	_, found, err := before.SpaceTransitionCursor(space)
	require.NoError(t, err)
	require.False(t, found)
	update, err := PrepareSpaceUpdate(register, change, cursor)
	require.NoError(t, err)
	_, err = e.store.Submit(ctx, e.read, update)
	require.Error(t, err)
	_, err = e.store.Submit(ctx, e.full, update)
	require.NoError(t, err)
	_, found, err = before.ActiveSpacePtr()
	require.NoError(t, err)
	require.False(t, found)
	clear, err := PrepareSetSpaceTransitionCursor(space, nil)
	require.NoError(t, err)
	stale, err := PrepareSpaceUpdate(clear, change)
	require.NoError(t, err)
	_, err = e.store.Submit(ctx, e.full, stale)
	require.ErrorIs(t, err, ErrConflict)
	after, err := e.store.Pin(ctx, e.read)
	require.NoError(t, err)
	defer after.Close()
	require.Greater(t, after.Stamp().SpaceRev, before.Stamp().SpaceRev)
	active, found, err := after.ActiveSpacePtr()
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, ptr, active)
	current, found, err := after.SpaceTransitionCursor(space)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, "first", current.After)
	_, err = PrepareSetSpaceTransitionCursor(space, &SpaceTransitionCursor{After: strings.Repeat("x", codec.MaxSingleRowBytes)})
	require.ErrorIs(t, err, ErrTooLarge)

	remember, err := PrepareRemember(RememberInput{Concept: "new", Content: "arrived during backfill"}, e.clock)
	require.NoError(t, err)
	written, err := e.store.Submit(ctx, e.full, remember)
	require.NoError(t, err)
	id := written.Result.(RememberResult).ID
	pending, err := e.store.Pin(ctx, e.read)
	require.NoError(t, err)
	defer pending.Close()
	job, found, err := pending.GetSpaceObligation(space, id)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, SpaceObligation{ID: id, InputRev: 1, Epoch: 1}, job)
	_, err = e.store.Submit(ctx, e.admin, PrepareClearVault(e.clock))
	require.NoError(t, err)
	_, err = e.store.Submit(ctx, e.full, cursor)
	require.ErrorIs(t, err, ErrIncarnationMismatch)
	rows, err := pending.ListSpaceObligations(space)
	require.NoError(t, err)
	require.Equal(t, []SpaceObligation{job}, rows)
	scope := prefix.Scope{DatasetID: e.store.PhysicalDatasetID(), VaultID: e.vaultID, IncarnationID: e.incID}
	for _, rng := range prefix.VaultClearRanges(scope) {
		it, err := e.store.db.NewIter(nil)
		require.NoError(t, err)
		it.SetBounds(rng.Lower, rng.Upper)
		require.False(t, it.First())
		require.NoError(t, it.Close())
	}
}
