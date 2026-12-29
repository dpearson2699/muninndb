package engine

import (
	"context"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/scrypster/muninndb/internal/app"
	"github.com/scrypster/muninndb/internal/auth"
	"github.com/scrypster/muninndb/internal/engine/activation"
	"github.com/scrypster/muninndb/internal/storage"
	"github.com/scrypster/muninndb/internal/transport/mbp"
)

func seedFork(h *versionHeadHarness) (string, string, string) {
	h.t.Helper()
	root, keep := seedRetentionChain(h)
	rival := h.write("orchard harvest", "Ladders are stored in the apple packing shed.")
	h.eng.waitWriteTimeIdle()
	target := h.mustParse(root)
	if err := h.eng.store.WriteAssociation(h.ctx, h.ws, h.mustParse(rival), target, &storage.Association{TargetID: target, RelType: storage.RelSupersedes, Weight: 0.9}); err != nil {
		h.t.Fatal(err)
	}
	return root, keep, rival
}

func TestResolveForkRecall(t *testing.T) {
	for _, action := range []string{"unlink", "retire_other"} {
		t.Run(action, func(t *testing.T) {
			h, cleanup := newVersionHeadHarness(t)
			defer cleanup()
			root, keep, rival := seedFork(h)
			if resp := h.recall(retentionQuery); !resp.Abstained || resp.AbstainedReason != activation.AbstainAmbiguousVersion {
				t.Fatalf("before repair: %+v", resp)
			}
			if resp := h.recall("apple packing shed"); itemByID(resp, rival) == nil {
				t.Fatalf("independent rival missing: %v", ids(resp))
			}
			req := &mbp.ResolveForkRequest{Vault: "default", Action: action, LineageID: root, KeepID: keep}
			if action == "unlink" {
				req.UnlinkIDs = []string{rival}
			} else {
				req.RetireIDs = []string{rival}
			}
			ctx := withMode(auth.ModeFull)
			if _, err := h.eng.ResolveFork(ctx, req); err != nil {
				t.Fatal(err)
			}
			resp := h.recall(retentionQuery)
			if len(resp.Activations) == 0 || resp.Activations[0].ID != keep || resp.Activations[0].SubstitutedFor != root || resp.Activations[0].ChainTruncated {
				t.Fatalf("after repair: %+v", resp)
			}
			if got := supersedersOf(t, h, root); len(got) != 1 || got[0] != keep {
				t.Fatalf("remaining successors: %v", got)
			}
			if got := itemByID(h.recall("apple packing shed"), rival); (got != nil) != (action == "unlink") {
				t.Fatalf("rival after %s: %+v", action, got)
			}
			h.eng.store.DrainProvenance()
			entries, err := h.eng.store.ProvenanceStore().Get(ctx, h.ws, h.mustParse(rival))
			if err != nil {
				t.Fatal(err)
			}
			found := false
			for _, entry := range entries {
				if entry.Operation == "resolve-fork" && strings.Contains(entry.Note, action) && strings.Contains(entry.Note, root) && strings.Contains(entry.Note, keep) {
					found = true
				}
			}
			if !found {
				t.Fatalf("missing fork decision: %+v", entries)
			}
			if _, err := h.eng.ResolveFork(ctx, req); err == nil || app.Classify(err).Code != app.CodeConflict {
				t.Fatalf("replay: %v", err)
			}
		})
	}
}

func TestResolveForkRequiresFullModeAndExactConsent(t *testing.T) {
	h, cleanup := newVersionHeadHarness(t)
	defer cleanup()
	root, keep, rival := seedFork(h)
	req := mbp.ResolveForkRequest{Vault: "default", LineageID: root, KeepID: keep, Action: "retire_other", RetireIDs: []string{rival}}
	refused := func(ctx context.Context, request mbp.ResolveForkRequest, code app.ErrorCode) {
		t.Helper()
		if _, err := h.eng.ResolveFork(ctx, &request); err == nil || app.Classify(err).Code != code {
			t.Fatalf("want %v, got %v", code, err)
		}
		if len(supersedersOf(t, h, root)) != 2 {
			t.Fatal("refusal changed the fork")
		}
	}
	for _, mode := range []string{"", "read_only", auth.ModeObserve, auth.ModeAppend, auth.ModeWrite} {
		refused(withMode(mode), req, app.CodePermissionDenied)
	}
	ctx := withMode(auth.ModeFull)
	refused(context.WithValue(ctx, auth.ContextVault, "other"), req, app.CodePermissionDenied)
	invalid := req
	invalid.Vault = "../test"
	refused(ctx, invalid, app.CodeInvalidArgument)
	missing := req
	missing.LineageID = storage.NewULID().String()
	refused(ctx, missing, app.CodeNotFound)
	for _, ids := range [][]string{nil, {rival, rival}, {keep}, {root}, {"bad"}, {rival[:25] + "!"}} {
		invalid = req
		invalid.RetireIDs = ids
		refused(ctx, invalid, app.CodeInvalidArgument)
	}
	next := h.evolve(rival, "orchard harvest", "Tools now hang beside the loading dock.")
	refused(ctx, req, app.CodeConflict)
	req.RetireIDs = append(req.RetireIDs, next)
	if _, err := h.eng.ResolveFork(ctx, &req); err != nil {
		t.Fatal(err)
	}
	if eng := readEngram(t, h.eng, "default", next); eng.State != storage.StateSoftDeleted || eng.ValidUntil.IsZero() {
		t.Fatalf("descendant still active: %+v", eng)
	}
}

func TestLineageHeadRechecksVisibilityAndInvalidatesOnFork(t *testing.T) {
	h, cleanup := newVersionHeadHarness(t)
	defer cleanup()
	root, head := seedRetentionChain(h)
	middle := head
	for i := 1; i < 100; i++ {
		head = h.evolve(head, "retention policy", "Cold storage revision "+strconv.Itoa(i))
	}
	rival := h.write("orchard", "Spare tools hang by the door.")
	h.eng.waitWriteTimeIdle()
	gate := newVisibilityGate(&activation.ActivateRequest{}, time.Now())
	checked := 0
	resolve := func() supersessionWalk {
		checked = 0
		return h.eng.resolveSupersessionHead(h.ctx, h.ws, h.mustParse(root), gate, func(eng *storage.Engram) bool {
			checked++
			return gate.Nameable(h.ctx, h.eng.store, h.ws, eng)
		})
	}
	if walk := resolve(); !walk.OK || walk.Head.ID.String() != head {
		t.Fatalf("cold lookup: %+v", walk)
	}
	if walk := resolve(); !walk.OK || walk.Head.ID.String() != head || checked != 1 {
		t.Fatalf("warm lookup: %+v, checked %d versions", walk, checked)
	}
	if _, err := h.eng.Claim(h.ctx, "default", head, "another-crew", 300); err != nil {
		t.Fatal(err)
	}
	if walk := resolve(); walk.OK || walk.Reason != supersessionBlockHidden {
		t.Fatalf("leased head: %+v", walk)
	}
	dst := h.mustParse(middle)
	if err := h.eng.store.WriteAssociation(h.ctx, h.ws, h.mustParse(rival), dst, &storage.Association{TargetID: dst, RelType: storage.RelSupersedes, Weight: 0.9}); err != nil {
		t.Fatal(err)
	}
	if walk := resolve(); walk.OK || walk.Reason != supersessionBlockAmbiguous {
		t.Fatalf("late fork: %+v", walk)
	}
}
