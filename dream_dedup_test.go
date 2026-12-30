package muninn

import (
	"fmt"
	"testing"
	"time"

	"github.com/scrypster/muninndb/internal/storage"
	"github.com/scrypster/muninndb/internal/transport/mbp"
	"github.com/stretchr/testify/require"
)

func TestDreamPreservesFactIdentity(t *testing.T) {
	ctx := t.Context()
	db, err := Open(t.TempDir())
	require.NoError(t, err)
	defer func() { require.NoError(t, db.Close()) }()
	const vault = "notes"
	stamp := time.Unix(1600000000, 0).UTC()
	var ids []string
	write := func(axis int, req mbp.WriteRequest) string {
		t.Helper()
		created := stamp.Add(time.Duration(len(ids)) * time.Hour)
		req.CreatedAt = &created
		req.Vault = vault
		if req.Concept == "" {
			req.Concept = "shipping"
		}
		req.Embedding = make([]float32, 32)
		req.Embedding[axis] = 1
		res, err := db.eng.Write(ctx, &req)
		require.NoError(t, err)
		ids = append(ids, res.ID)
		return res.ID
	}
	for i := range 20 {
		write(i, mbp.WriteRequest{Content: fmt.Sprintf("unrelated entry %d", i)})
	}
	expired, future := stamp.AddDate(1, 0, 0), stamp.AddDate(50, 0, 0)
	current := write(20, mbp.WriteRequest{Content: "Orchard ships blueberries today."})
	write(20, mbp.WriteRequest{Content: "Orchard ships daily.", ValidUntil: &expired})
	write(20, mbp.WriteRequest{Content: "Orchard ships tomorrow.", ValidFrom: &future})
	write(20, mbp.WriteRequest{Content: "Orchard team ships today.", ValidUntil: &future})

	past := write(21, mbp.WriteRequest{Content: "Apricot delivery."})
	head := write(22, mbp.WriteRequest{Content: "Plum delivery."})
	write(22, mbp.WriteRequest{Content: "Plums delivered."})
	_, err = db.eng.Link(ctx, &mbp.LinkRequest{Vault: vault, SourceID: head, TargetID: past, RelType: uint16(storage.RelSupersedes), Weight: 1})
	require.NoError(t, err)

	source := mbp.WriteRequest{Content: "Pear delivery.", UpsertMode: true, IdempotentID: "first"}
	first := write(23, source)
	second := source
	second.IdempotentID = "second"
	require.NotEqual(t, first, write(23, second))

	winner := write(24, mbp.WriteRequest{Content: "Peach delivery.", Confidence: 1})
	loser := write(24, mbp.WriteRequest{Content: "Peaches delivered.", Confidence: .01})
	for i, pair := range [][2]string{
		{"Maintenance starts on Friday.", "Friday is the scheduled maintenance day."},
		{"Testing starts on Monday.", "Testing starts on Monday"},
	} {
		axis := 25 + i
		staging := write(axis, mbp.WriteRequest{Concept: "staging", Content: pair[0], Confidence: .5})
		_, err = db.eng.Forget(ctx, &mbp.ForgetRequest{Vault: vault, ID: staging})
		require.NoError(t, err)
		production := write(axis, mbp.WriteRequest{Concept: "production", Content: pair[0], Confidence: .5})
		require.NotEqual(t, staging, production)
		_, err = db.eng.Restore(ctx, vault, staging)
		require.NoError(t, err)
		write(axis, mbp.WriteRequest{Concept: "development", Content: pair[1], Confidence: 1})
	}
	db.eng.WaitWriteTimeIdle()
	checkRecall := func(query, id string) {
		t.Helper()
		hits, err := db.Recall(ctx, vault, query, 10)
		require.NoError(t, err)
		if len(hits) == 0 || hits[0].ID != id {
			t.Errorf("recall %q: want %s first, got %v", query, id, hits)
		}
	}
	checkRecall("apricot", head)
	ws := db.store.ResolveVaultPrefix(vault)
	for _, dry := range []bool{true, false} {
		report, err := db.Dream(ctx, DreamOpts{Scope: vault, Force: true, DryRun: dry})
		require.NoError(t, err)
		require.Len(t, report.Reports, 1)
		r := report.Reports[0]
		require.Empty(t, r.Errors)
		if r.Orient.WithEmbed != 30 || r.MergedEngrams != 1 {
			t.Errorf("dry=%v: got %d eligible, %d merged, want 30 eligible and one merge", dry, r.Orient.WithEmbed, r.MergedEngrams)
		}
		for _, key := range ids[20:] {
			id, err := storage.ParseULID(key)
			require.NoError(t, err)
			row, err := db.store.GetEngramUncached(ctx, ws, id)
			require.NoError(t, err)
			want := storage.StateActive
			if !dry && key == loser {
				want = storage.StateArchived
			}
			if row.State != want {
				t.Errorf("dry=%v: %q is %v, want %v", dry, row.Content, row.State, want)
			}
			if key == winner && !row.LastAccess.Equal(row.CreatedAt) {
				t.Errorf("dry=%v: last access changed from %v to %v", dry, row.CreatedAt, row.LastAccess)
			}
		}
		checkRecall("apricot", head)
	}
	checkRecall("blueberries", current)
	checkRecall("peach", winner)
	require.Equal(t, first, write(23, source))
}
