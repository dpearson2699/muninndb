package storage

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestRetentionPruneRechecksStoredCreationTime(t *testing.T) {
	env := newTestEnv(t)
	ctx := t.Context()
	created := env.clock.NowUnixNano()
	write, err := PrepareRemember(RememberInput{Concept: "alloy", Content: "Contains copper", Importance: .9}, env.clock)
	require.NoError(t, err)
	commit, err := env.store.Submit(ctx, env.full, write)
	require.NoError(t, err)
	id := commit.Result.(RememberResult).ID
	prune := func(cutoff int64) bool {
		t.Helper()
		cmd, err := PrepareRetentionPrune(id, cutoff)
		require.NoError(t, err)
		commit, err := env.store.Submit(ctx, env.full, cmd)
		require.NoError(t, err)
		return commit.Result.(HardDeleteResult).Deleted
	}

	require.False(t, prune(created))
	require.True(t, prune(created+1))
	require.False(t, prune(created+1))
	explicit, err := PrepareHardDelete(id)
	require.NoError(t, err)
	_, err = env.store.Submit(ctx, env.full, explicit)
	require.ErrorIs(t, err, ErrNotFound)
}
