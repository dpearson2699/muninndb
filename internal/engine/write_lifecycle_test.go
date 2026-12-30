package engine

import (
	"crypto/sha256"
	"testing"
	"time"

	"github.com/scrypster/muninndb/internal/auth"
	"github.com/scrypster/muninndb/internal/storage"
	"github.com/scrypster/muninndb/internal/transport/mbp"
	"github.com/scrypster/muninndb/internal/v2/v2test"
	"github.com/stretchr/testify/require"
)

func TestContentWriteAndConsolidationAcceptLiveStates(t *testing.T) {
	for _, state := range []storage.LifecycleState{
		storage.StatePlanning, storage.StateActive, storage.StatePaused,
		storage.StateBlocked, storage.StateCompleted, storage.StateCancelled,
	} {
		t.Run(state.String(), func(t *testing.T) {
			h, cleanup := newVersionHeadHarness(t)
			defer cleanup()
			source := h.write("garden", "The tool shed is north of the orchard.")
			other := h.write("garden", "The forester manages the tools.")
			h.eng.WaitWriteTimeIdle()
			b := h.eng.store.NewBatch()
			defer b.Discard()
			require.NoError(t, b.UpdateEngramState(h.ctx, h.ws, h.mustParse(source), state))
			require.NoError(t, b.Commit())

			require.Equal(t, source, h.write("garden", "The tool shed is north of the orchard."))
			result, err := h.eng.Consolidate(h.ctx, "default", []string{source, other}, "The forester manages the northern tool shed.")
			require.NoError(t, err)
			require.Empty(t, result.Warnings)
			require.ElementsMatch(t, []string{source, other}, result.Archived)
		})
	}
}

func TestContentWriteRequiresLiveHead(t *testing.T) {
	for _, state := range []string{"archived", "restored predecessor"} {
		t.Run(state, func(t *testing.T) {
			h, cleanup := newVersionHeadHarness(t)
			defer cleanup()
			req := writeReq("default", "hibiscus", "Hibiscus petals bloom on Thursday.")
			old := h.write(req.Concept, req.Content)
			h.eng.WaitWriteTimeIdle()
			if state == "archived" {
				b := h.eng.store.NewBatch()
				defer b.Discard()
				require.NoError(t, b.UpdateEngramState(h.ctx, h.ws, h.mustParse(old), storage.StateArchived))
				require.NoError(t, b.Commit())
			} else {
				h.evolve(old, req.Concept, "Garden hours now include Sunday.")
				_, err := h.eng.Restore(h.ctx, req.Vault, old)
				require.NoError(t, err)
			}
			before := h.engram(old).AccessCount
			rows, errs := h.eng.WriteBatch(h.ctx, []*mbp.WriteRequest{req})
			require.NoError(t, errs[0])
			require.NotEqual(t, old, rows[0].ID)
			require.Contains(t, ids(h.recall("hibiscus")), rows[0].ID)
			again, err := h.eng.Write(h.ctx, req)
			require.NoError(t, err)
			require.Equal(t, rows[0].ID, again.ID)
			require.Equal(t, "duplicate_content", again.Hint)
			require.Equal(t, before, h.engram(old).AccessCount)
		})
	}
}

func TestUpsertSupersedesDisqualifiesConsolidationSurvivorAndContentMatch(t *testing.T) {
	eng, store, done := testEnvWithBackend(t, v2test.Publisher{Store: v2test.New(t)})
	defer done()
	h := &versionHeadHarness{eng: eng, t: t, ctx: t.Context(), ws: store.ResolveVaultPrefix("default")}
	old := h.write(wheelConcept, wheelOld)
	other := h.write(glazeConcept, glazeOld)
	inputs := []string{old, other}
	var successor string
	ctx := v2test.BeforeBatch(h.ctx, func() {
		req := supersedingReq(viaRelationships, wheelConcept, wheelNew, old)
		req.UpsertMode, req.IdempotentID = true, "studio-handbook/wheels"
		row, err := eng.Write(h.ctx, req)
		require.NoError(t, err)
		successor = row.ID
	})
	result, err := eng.Consolidate(ctx, "default", inputs, wheelOld)
	require.ErrorIs(t, err, storage.ErrConflict)
	require.Nil(t, result)
	require.Empty(t, h.successors(other))

	result, err = eng.Consolidate(h.ctx, "default", inputs, "Studio maintenance schedule.")
	require.NoError(t, err)
	require.Equal(t, []string{other}, result.Archived)
	require.Len(t, result.Warnings, 1)
	require.Equal(t, []string{successor}, h.successors(old))
	require.NotEqual(t, old, h.write(wheelConcept, wheelOld))
}

func TestUpsertCannotForkConsolidatedSource(t *testing.T) {
	h, done := newVersionHeadHarness(t)
	defer done()
	old := h.write("retention policy", "Telemetry rows older than ninety days are purged nightly by the vacuum sweeper.")
	other := h.write("schedule", "A weekend report covers load shedding.")
	result, err := h.eng.Consolidate(h.ctx, "default", []string{old, other}, "Aged instrumentation records are compacted into cold shards each quarter. Reports run on Saturday.")
	require.NoError(t, err)
	summary := []string{result.MergedID.String()}
	recall := func() []string {
		return ids(h.recall(retentionQuery, func(req *mbp.ActivateRequest) { req.ReadOnly = true }))
	}
	require.Equal(t, summary, recall())
	before := h.countEngrams()
	for _, field := range bothSupersedesFields {
		req := supersedingReq(field, "lunch", "Fresh fruit is served on the terrace.", old)
		req.UpsertMode, req.IdempotentID = true, "daily-report"
		row, err := h.eng.Write(h.ctx, req)
		require.ErrorIs(t, err, ErrEvolveTargetSuperseded)
		require.Nil(t, row)
		rows, errs := h.eng.WriteBatch(h.ctx, []*mbp.WriteRequest{req})
		require.ErrorIs(t, errs[0], ErrEvolveTargetSuperseded)
		require.Nil(t, rows[0])
		owner, err := h.eng.store.GetUpsertKey(h.ctx, h.ws, sha256.Sum256([]byte(req.IdempotentID)))
		require.NoError(t, err)
		require.Zero(t, owner)
		require.Equal(t, before, h.countEngrams())
		require.Equal(t, summary, h.successors(old))
		require.Equal(t, summary, recall())
	}
}

func TestUpsertRecreationSkipsOnlyItsOwnSupersession(t *testing.T) {
	h, done := newVersionHeadHarness(t)
	defer done()
	old := h.write(wheelConcept, wheelOld)
	other := h.write(glazeConcept, glazeOld)
	rival := h.write(glazeConcept, glazeNew)
	h.linkSupersedes(rival, other)
	req := supersedingReq(viaAssociations, wheelConcept, wheelNew, old)
	req.UpsertMode, req.IdempotentID = true, "studio-handbook/wheels"
	first, err := h.eng.Write(h.ctx, req)
	require.NoError(t, err)
	h.linkSupersedes(first.ID, old)
	h.linkSupersedes(first.ID, old)
	req.Content = "Check wheel bearings every month."
	moved, err := h.eng.Write(h.ctx, req)
	require.NoError(t, err)
	h.evolve(moved.ID, wheelConcept, "Check wheel bearings every week.")
	owner := func() storage.ULID {
		id, err := h.eng.store.GetUpsertKey(h.ctx, h.ws, sha256.Sum256([]byte(req.IdempotentID)))
		require.NoError(t, err)
		return id
	}
	req.Relationships = []mbp.InlineRelationship{{TargetID: other, Relation: "supersedes", Weight: 1}}
	before := h.countEngrams()
	_, err = h.eng.Write(h.ctx, req)
	require.ErrorIs(t, err, ErrEvolveTargetSuperseded)
	require.Equal(t, h.mustParse(moved.ID), owner())
	require.Equal(t, before, h.countEngrams())
	require.Equal(t, []string{rival}, h.successors(other))
	req.Relationships[0].Relation = "supports"
	created, err := h.eng.Write(h.ctx, req)
	require.NoError(t, err)
	require.Equal(t, "upsert-created", created.Hint)
	pinned := owner()
	require.Equal(t, h.mustParse(created.ID), pinned)
	require.Equal(t, []string{first.ID}, h.successors(old))
	edges, err := h.eng.store.GetAssociations(h.ctx, h.ws, []storage.ULID{pinned}, 0)
	require.NoError(t, err)
	require.Len(t, edges[pinned], 1)
	require.Equal(t, storage.RelSupports, edges[pinned][0].RelType)
	require.Equal(t, h.mustParse(other), edges[pinned][0].TargetID)
}

func TestUpsertRecreationCannotReplaceRestoredOwner(t *testing.T) {
	eng, store, done := testEnvWithBackend(t, v2test.Publisher{Store: v2test.New(t)})
	defer done()
	h := &versionHeadHarness{eng: eng, t: t, ctx: t.Context(), ws: store.ResolveVaultPrefix("default")}
	old := h.write(wheelConcept, wheelOld)
	req := supersedingReq(viaRelationships, wheelConcept, wheelNew, old)
	req.UpsertMode, req.IdempotentID = true, "studio-handbook/wheels"
	original, err := eng.Write(h.ctx, req)
	require.NoError(t, err)
	h.softDelete(original.ID)
	ctx := v2test.BeforeBatch(h.ctx, func() {
		_, err := eng.Restore(h.ctx, "default", original.ID)
		require.NoError(t, err)
	})
	_, err = eng.Write(ctx, req)
	require.ErrorIs(t, err, storage.ErrConflict)
	require.Equal(t, 2, h.countEngrams())
	require.Equal(t, []string{original.ID}, h.successors(old))
	retry, err := eng.Write(h.ctx, req)
	require.NoError(t, err)
	require.Equal(t, original.ID, retry.ID)
	require.Equal(t, "upsert-identical", retry.Hint)
}

func TestBareSupersessionWinsBeforeInlineCommit(t *testing.T) {
	eng, store, done := testEnvWithBackend(t, v2test.Publisher{Store: v2test.New(t)})
	defer done()
	h := &versionHeadHarness{eng: eng, t: t, ctx: t.Context(), ws: store.ResolveVaultPrefix("default")}
	old := h.write(wheelConcept, wheelOld)
	other := h.write(glazeConcept, glazeOld)
	var winner storage.ULID
	ctx := v2test.BeforeBatch(h.ctx, func() {
		var err error
		winner, err = store.WriteEngram(h.ctx, h.ws, &storage.Engram{
			Concept: wheelConcept, Content: wheelNew,
			Associations: []storage.Association{{TargetID: h.mustParse(old), RelType: storage.RelSupersedes, Weight: 1}},
		})
		require.NoError(t, err)
	})
	_, err := eng.Write(ctx, supersedingReq(viaRelationships, "new rule", "Store the wheels separately.", other, old))
	require.ErrorIs(t, err, ErrEvolveTargetSuperseded)
	require.Equal(t, []string{winner.String()}, h.successors(old))
	require.Equal(t, 3, h.countEngrams())
	require.True(t, h.engram(old).ValidUntil.IsZero())
	_, err = eng.Link(h.ctx, &mbp.LinkRequest{Vault: "default", SourceID: old, TargetID: other, RelType: uint16(storage.RelSupersedes), Weight: 1})
	require.ErrorIs(t, err, ErrEvolveTargetSuperseded)
	require.Empty(t, h.successors(other))
	require.True(t, h.engram(other).ValidUntil.IsZero())
}

func TestContentWritePreservesValidityWindows(t *testing.T) {
	start := time.Date(2010, 1, 1, 0, 0, 0, 0, time.UTC)
	change := start.AddDate(1, 0, 0)
	end := start.AddDate(60, 0, 0)
	plain := writeReq("default", "hibiscus", "Hibiscus petals bloom on Thursday.")
	past, current := *plain, *plain
	past.ValidFrom, past.ValidUntil = &start, &change
	current.ValidFrom, current.ValidUntil = &change, &end
	for _, mode := range []string{"plain first", "window first", "one batch"} {
		t.Run(mode, func(t *testing.T) {
			h, cleanup := newVersionHeadHarness(t)
			defer cleanup()
			write := func(req *mbp.WriteRequest) string {
				t.Helper()
				row, err := h.eng.Write(h.ctx, req)
				require.NoError(t, err)
				return row.ID
			}
			var ordinary, live, history string
			switch mode {
			case "plain first":
				ordinary, live, history = write(plain), write(&current), write(&past)
			case "window first":
				live, ordinary, history = write(&current), write(plain), write(&past)
			case "one batch":
				rows, errs := h.eng.WriteBatch(h.ctx, []*mbp.WriteRequest{plain, &current, &past})
				for _, err := range errs {
					require.NoError(t, err)
				}
				ordinary, live, history = rows[0].ID, rows[1].ID, rows[2].ID
			}
			require.NotEqual(t, ordinary, live)
			require.NotEqual(t, ordinary, history)
			require.NotEqual(t, live, history)
			for when, want := range map[time.Time]string{start: history, change: live} {
				hits := h.recall("hibiscus", func(r *mbp.ActivateRequest) { r.AsOf, r.ReadOnly = &when, true })
				require.Equal(t, []string{want}, ids(hits))
			}
			rows, errs := h.eng.WriteBatch(h.ctx, []*mbp.WriteRequest{plain, &current})
			require.NoError(t, errs[0])
			require.NoError(t, errs[1])
			require.Equal(t, ordinary, rows[0].ID)
			require.Equal(t, live, rows[1].ID)
		})
	}
}

func TestContentWritePreservesDeclaredStartOnLinkedHead(t *testing.T) {
	h, cleanup := newVersionHeadHarness(t)
	defer cleanup()
	old := h.write("garden", "Closed on Sundays.")
	at := time.Date(2010, 1, 1, 0, 0, 0, 0, time.UTC)
	req := writeReq("default", "garden", "Open on Sundays.")
	req.CreatedAt, req.ValidFrom = &at, &at
	head, err := h.eng.Write(h.ctx, req)
	require.NoError(t, err)
	h.linkSupersedes(head.ID, old)
	require.NotEqual(t, head.ID, h.write(req.Concept, req.Content))
}

func TestContentWriteBatchMatchesOnlyEquivalentLiveWindows(t *testing.T) {
	h, cleanup := newVersionHeadHarness(t)
	defer cleanup()
	start := time.Date(2010, 1, 1, 0, 0, 0, 0, time.UTC)
	end := start.AddDate(60, 0, 0)
	window := func(from, until time.Time) *mbp.WriteRequest {
		req := writeReq("default", "garden", "The garden opens on Sunday.")
		req.ValidFrom, req.ValidUntil = &from, &until
		return req
	}
	expired := window(start, start.AddDate(1, 0, 0))
	rows, errs := h.eng.WriteBatch(h.ctx, []*mbp.WriteRequest{
		window(start, end), window(start.Add(time.Nanosecond), end), window(start, end.Add(time.Nanosecond)),
		window(start.In(time.FixedZone("west", -3600)), end), expired, expired,
	})
	for _, err := range errs {
		require.NoError(t, err)
	}
	require.NotEqual(t, rows[0].ID, rows[1].ID)
	require.NotEqual(t, rows[0].ID, rows[2].ID)
	require.Equal(t, rows[0].ID, rows[3].ID)
	require.NotEqual(t, rows[4].ID, rows[5].ID)
}

func TestContentWriteValidatesBeforeReinforcement(t *testing.T) {
	h, cleanup := newVersionHeadHarness(t)
	defer cleanup()
	ctx := withMode(auth.ModeAppend)
	req := writeReq("default", "garden", "The garden opens on Sunday.")
	old := h.write(req.Concept, req.Content)
	before := h.engram(old).AccessCount
	at := time.Date(2010, 1, 1, 0, 0, 0, 0, time.UTC)
	unknown, verified, empty := *req, *req, *req
	unknown.Trust, verified.Trust = "unknown", "verified"
	empty.ValidFrom, empty.ValidUntil = &at, &at
	invalid := []*mbp.WriteRequest{&unknown, &verified, &empty}
	for _, bad := range invalid {
		_, err := h.eng.Write(ctx, bad)
		require.ErrorIs(t, err, ErrInvalidRequest)
	}
	_, errs := h.eng.WriteBatch(ctx, invalid)
	for _, err := range errs {
		require.ErrorIs(t, err, ErrInvalidRequest)
	}
	require.Equal(t, before, h.engram(old).AccessCount)
}

func TestContentWriteBatchInvalidItemDoesNotClaimContent(t *testing.T) {
	h, cleanup := newVersionHeadHarness(t)
	defer cleanup()
	req := writeReq("default", "garden", "The garden opens on Sunday.")
	bad := *req
	bad.Trust = "unknown"
	rows, errs := h.eng.WriteBatch(h.ctx, []*mbp.WriteRequest{&bad, req, &bad})
	require.ErrorIs(t, errs[0], ErrInvalidRequest)
	require.NoError(t, errs[1])
	require.ErrorIs(t, errs[2], ErrInvalidRequest)
	require.Equal(t, req.Content, h.engram(rows[1].ID).Content)
}
