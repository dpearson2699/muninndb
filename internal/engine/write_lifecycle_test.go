package engine

import (
	"testing"
	"time"

	"github.com/scrypster/muninndb/internal/auth"
	"github.com/scrypster/muninndb/internal/storage"
	"github.com/scrypster/muninndb/internal/transport/mbp"
	"github.com/stretchr/testify/require"
)

func TestContentWriteRequiresActiveHead(t *testing.T) {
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
			var ordinary, live, history string
			switch mode {
			case "plain first":
				ordinary = h.write(plain.Concept, plain.Content)
				live = writeValidityEngram(t, h.eng, plain.Vault, plain.Concept, plain.Content, &change, &end)
				history = writeValidityEngram(t, h.eng, plain.Vault, plain.Concept, plain.Content, &start, &change)
			case "window first":
				live = writeValidityEngram(t, h.eng, plain.Vault, plain.Concept, plain.Content, &change, &end)
				ordinary = h.write(plain.Concept, plain.Content)
				history = writeValidityEngram(t, h.eng, plain.Vault, plain.Concept, plain.Content, &start, &change)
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
