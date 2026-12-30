package consolidation

import (
	"math"
	"testing"
	"time"

	"github.com/scrypster/muninndb/internal/storage"
	"github.com/stretchr/testify/require"
)

func TestDreamChecksThresholdAgainstSurvivor(t *testing.T) {
	const vault = "shipping"
	rows := dreamRows(20)
	stamp := time.Unix(1600000000, 0).UTC()
	for i := range 3 {
		rows[i].CreatedAt = stamp.Add(time.Duration(i) * time.Hour)
		rows[i].LastAccess = rows[i].CreatedAt
	}
	rows[0].Embedding = dreamVector(0, .96, .28)
	rows[0].Confidence = 1
	rows[0].AccessCount = math.MaxUint32
	rows[1].Embedding = dreamVector(0, .96, -.28)
	rows[2].Embedding = dreamVector(0, 1)
	rows[2].Content = "France has its capital in Paris."
	w, ids := writeDreamRows(t, vault, rows)
	store := w.Engine.Store()
	ws := store.ResolveVaultPrefix(vault)
	for _, dry := range []bool{true, false} {
		r := runDream(t, w, vault, dry).Reports[0]
		if r.MergedEngrams != 1 {
			t.Errorf("dry=%v: merged %d, want only the middle vector", dry, r.MergedEngrams)
		}
	}
	for i, want := range []storage.LifecycleState{storage.StateActive, storage.StateActive, storage.StateArchived} {
		row, err := store.GetEngramUncached(t.Context(), ws, ids[i])
		require.NoError(t, err)
		if row.State != want {
			t.Errorf("row %d is %v, want %v", i, row.State, want)
		}
		if i == 0 && (row.AccessCount != math.MaxUint32 || !row.LastAccess.Equal(stamp)) {
			t.Errorf("survivor count=%d last access=%v, want saturated count and original access %v", row.AccessCount, row.LastAccess, stamp)
		}
	}
}
