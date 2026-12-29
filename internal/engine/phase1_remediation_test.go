package engine

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cockroachdb/pebble"
	"github.com/scrypster/muninndb/internal/auth"
	"github.com/scrypster/muninndb/internal/plugin"
	"github.com/scrypster/muninndb/internal/storage"
	"github.com/scrypster/muninndb/internal/transport/mbp"
)

func TestApplyEnrichment_RepeatedSummaryReplacementsAdvanceStageRevAndRejectStale(t *testing.T) {
	eng, cleanup := testEnv(t)
	defer cleanup()

	ctx := context.Background()
	w, err := eng.Write(ctx, &mbp.WriteRequest{
		Vault:   "default",
		Concept: "summary-cas-test",
		Content: "Initial memory body for monotonic stage revision testing.",
	})
	if err != nil {
		t.Fatalf("Write: %v", err)
	}
	id, err := storage.ParseULID(w.ID)
	if err != nil {
		t.Fatalf("ParseULID: %v", err)
	}

	cands, _, _, err := eng.GetEnrichmentCandidates(ctx, "default", nil, storage.ULID{}, 10)
	if err != nil || len(cands) != 1 {
		t.Fatalf("GetEnrichmentCandidates = (%d, %v), want 1", len(cands), err)
	}
	inputRev := cands[0].InputRev
	if cands[0].StageRevs["summary"] != 0 {
		t.Fatalf("initial stage_revs.summary = %d, want 0", cands[0].StageRevs["summary"])
	}

	rev0 := uint64(0)
	if _, err := eng.ApplyEnrichment(ctx, "default", &EnrichmentApplyRequest{
		ID:               w.ID,
		Summary:          "summary v1",
		StagesCompleted:  []string{"summary"},
		ExpectedInputRev: &inputRev,
		ExpectedStageRev: &rev0,
	}); err != nil {
		t.Fatalf("first summary apply failed: %v", err)
	}

	wsPrefix := eng.store.ResolveVaultPrefix("default")
	_, revs1, err := eng.store.GetDigestState(ctx, wsPrefix, id)
	if err != nil {
		t.Fatalf("GetDigestState 1: %v", err)
	}
	if revs1.Summary != 1 {
		t.Fatalf("after first apply stage_revs.summary = %d, want 1", revs1.Summary)
	}

	rev1 := uint64(1)
	if _, err := eng.ApplyEnrichment(ctx, "default", &EnrichmentApplyRequest{
		ID:               w.ID,
		Summary:          "summary v2",
		StagesCompleted:  []string{"summary"},
		ExpectedInputRev: &inputRev,
		ExpectedStageRev: &rev1,
	}); err != nil {
		t.Fatalf("second summary replacement failed: %v", err)
	}

	_, revs2, err := eng.store.GetDigestState(ctx, wsPrefix, id)
	if err != nil {
		t.Fatalf("GetDigestState 2: %v", err)
	}
	if revs2.Summary != 2 {
		t.Fatalf("after second apply stage_revs.summary = %d, want 2", revs2.Summary)
	}

	_, err = eng.ApplyEnrichment(ctx, "default", &EnrichmentApplyRequest{
		ID:               w.ID,
		Summary:          "stale concurrent summary v2b",
		StagesCompleted:  []string{"summary"},
		ExpectedInputRev: &inputRev,
		ExpectedStageRev: &rev1,
	})
	if !errors.Is(err, ErrEnrichmentConflict) {
		t.Fatalf("stale summary replacement err = %v, want ErrEnrichmentConflict", err)
	}

	got, err := eng.store.GetEngram(ctx, wsPrefix, id)
	if err != nil {
		t.Fatalf("GetEngram: %v", err)
	}
	if got.Summary != "summary v2" {
		t.Fatalf("summary overwritten by stale write: got %q, want %q", got.Summary, "summary v2")
	}
}

func TestApplyEnrichment_EntityRelationshipAndEmptyStagesAdvanceUpdatedAt(t *testing.T) {
	eng, cleanup := testEnv(t)
	defer cleanup()

	ctx := context.Background()
	w1, err := eng.Write(ctx, &mbp.WriteRequest{
		Vault:   "default",
		Concept: "cas-target-a",
		Content: "Target A memory for legacy expected_updated_at CAS.",
	})
	if err != nil {
		t.Fatalf("Write 1: %v", err)
	}

	wsPrefix := eng.store.ResolveVaultPrefix("default")
	id1, _ := storage.ParseULID(w1.ID)

	before, err := eng.store.GetEngram(ctx, wsPrefix, id1)
	if err != nil {
		t.Fatalf("GetEngram initial: %v", err)
	}
	t0 := before.UpdatedAt

	if _, err := eng.ApplyEnrichment(ctx, "default", &EnrichmentApplyRequest{
		ID:                w1.ID,
		Entities:          []EnrichmentApplyEntity{{Name: "AlphaService", Type: "service", Confidence: 0.9}},
		StagesCompleted:   []string{"entities"},
		ExpectedUpdatedAt: t0,
	}); err != nil {
		t.Fatalf("entity-only ApplyEnrichment: %v", err)
	}
	afterEntities, err := eng.store.GetEngram(ctx, wsPrefix, id1)
	if err != nil {
		t.Fatalf("GetEngram after entities: %v", err)
	}
	if !afterEntities.UpdatedAt.After(t0) {
		t.Fatalf("entity-only apply did not advance UpdatedAt: before=%v after=%v", t0, afterEntities.UpdatedAt)
	}
	if _, err := eng.ApplyEnrichment(ctx, "default", &EnrichmentApplyRequest{
		ID:                w1.ID,
		Entities:          []EnrichmentApplyEntity{{Name: "StaleEntity", Type: "service", Confidence: 0.9}},
		StagesCompleted:   []string{"entities"},
		ExpectedUpdatedAt: t0,
	}); !errors.Is(err, ErrEnrichmentConflict) {
		t.Fatalf("stale entity-only apply err = %v, want ErrEnrichmentConflict", err)
	}

	t1 := afterEntities.UpdatedAt
	if _, err := eng.ApplyEnrichment(ctx, "default", &EnrichmentApplyRequest{
		ID: w1.ID,
		Relationships: []EnrichmentApplyRelationship{
			{FromEntity: "AlphaService", ToEntity: "BetaService", RelType: "supports", Weight: 0.8},
		},
		StagesCompleted:   []string{"relationships"},
		ExpectedUpdatedAt: t1,
	}); err != nil {
		t.Fatalf("relationship-only ApplyEnrichment: %v", err)
	}
	afterRels, err := eng.store.GetEngram(ctx, wsPrefix, id1)
	if err != nil {
		t.Fatalf("GetEngram after rels: %v", err)
	}
	if !afterRels.UpdatedAt.After(t1) {
		t.Fatalf("relationship-only apply did not advance UpdatedAt: before=%v after=%v", t1, afterRels.UpdatedAt)
	}
	if _, err := eng.ApplyEnrichment(ctx, "default", &EnrichmentApplyRequest{
		ID: w1.ID,
		Relationships: []EnrichmentApplyRelationship{
			{FromEntity: "AlphaService", ToEntity: "GammaService", RelType: "supports", Weight: 0.5},
		},
		StagesCompleted:   []string{"relationships"},
		ExpectedUpdatedAt: t1,
	}); !errors.Is(err, ErrEnrichmentConflict) {
		t.Fatalf("stale relationship-only apply err = %v, want ErrEnrichmentConflict", err)
	}

	t2 := afterRels.UpdatedAt
	if _, err := eng.ApplyEnrichment(ctx, "default", &EnrichmentApplyRequest{
		ID:                w1.ID,
		StagesCompleted:   []string{"entities"},
		ExpectedUpdatedAt: t2,
	}); err != nil {
		t.Fatalf("empty-stage ApplyEnrichment: %v", err)
	}
	afterEmpty, err := eng.store.GetEngram(ctx, wsPrefix, id1)
	if err != nil {
		t.Fatalf("GetEngram after empty stage: %v", err)
	}
	if !afterEmpty.UpdatedAt.After(t2) {
		t.Fatalf("empty-stage apply did not advance UpdatedAt: before=%v after=%v", t2, afterEmpty.UpdatedAt)
	}
	if _, err := eng.ApplyEnrichment(ctx, "default", &EnrichmentApplyRequest{
		ID:                w1.ID,
		StagesCompleted:   []string{"entities"},
		ExpectedUpdatedAt: t2,
	}); !errors.Is(err, ErrEnrichmentConflict) {
		t.Fatalf("stale empty-stage apply err = %v, want ErrEnrichmentConflict", err)
	}
}

func TestApplyEnrichment_CancelledContextCommitsNothingAtomically(t *testing.T) {
	eng, cleanup := testEnv(t)
	defer cleanup()

	ctx := context.Background()
	w1, err := eng.Write(ctx, &mbp.WriteRequest{
		Vault:   "default",
		Concept: "atomic-rollback-a",
		Content: "Memory body for cancelled apply atomicity verification.",
	})
	if err != nil {
		t.Fatalf("Write 1: %v", err)
	}

	wsPrefix := eng.store.ResolveVaultPrefix("default")
	id1, _ := storage.ParseULID(w1.ID)
	before, err := eng.store.GetEngram(ctx, wsPrefix, id1)
	if err != nil {
		t.Fatalf("GetEngram before: %v", err)
	}

	applyCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	var stagedBeforeCommit atomic.Bool
	restoreHook := storage.SetRMWHookForTesting(func(op string, _ [8]byte, hookID storage.ULID) {
		if op == "ApplyManualEnrichment:beforeCommit" && hookID == id1 {
			stagedBeforeCommit.Store(true)
			cancel()
		}
	})
	defer restoreHook()

	_, err = eng.ApplyEnrichment(applyCtx, "default", &EnrichmentApplyRequest{
		ID:                w1.ID,
		ExpectedUpdatedAt: before.UpdatedAt,
		Summary:           "must not commit",
		Entities: []EnrichmentApplyEntity{
			{Name: "GhostEntity", Type: "service", Confidence: 0.9},
		},
		Relationships: []EnrichmentApplyRelationship{
			{FromEntity: "GhostEntity", ToEntity: "OtherEntity", RelType: "supports", Weight: 0.9},
		},
		StagesCompleted: []string{"summary", "entities", "relationships"},
	})
	if !stagedBeforeCommit.Load() {
		t.Fatal("ApplyManualEnrichment:beforeCommit hook never fired — rollback path was not exercised after staging")
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("ApplyEnrichment with post-stage cancelled ctx err = %v, want context.Canceled", err)
	}

	after, err := eng.store.GetEngram(ctx, wsPrefix, id1)
	if err != nil {
		t.Fatalf("GetEngram after: %v", err)
	}
	if after.Summary != before.Summary {
		t.Fatalf("summary partially committed on mid-batch rollback: %q", after.Summary)
	}
	if !after.UpdatedAt.Equal(before.UpdatedAt) {
		t.Fatalf("UpdatedAt mutated on mid-batch rollback: %v -> %v", before.UpdatedAt, after.UpdatedAt)
	}
	flags, revs, err := eng.store.GetDigestState(ctx, wsPrefix, id1)
	if !errors.Is(err, pebble.ErrNotFound) {
		t.Fatalf("expected pebble.ErrNotFound for uncommitted digest state, got flags=%d revs=%+v err=%v", flags, revs, err)
	}
	tl, err := eng.GetEntityTimeline(ctx, "default", "GhostEntity", 10)
	if err != nil {
		t.Fatalf("GetEntityTimeline: %v", err)
	}
	if tl.Exists || len(tl.Entries) != 0 {
		t.Fatalf("entity partially committed on mid-batch rollback: %+v", tl)
	}
}

type blockingReplayPlugin struct {
	entered chan struct{}
	release chan struct{}
	result  *plugin.EnrichmentResult
}

func (p *blockingReplayPlugin) Name() string                                        { return "blocking-replay-test" }
func (p *blockingReplayPlugin) Tier() plugin.PluginTier                             { return plugin.TierEnrich }
func (p *blockingReplayPlugin) Init(_ context.Context, _ plugin.PluginConfig) error { return nil }
func (p *blockingReplayPlugin) Close() error                                        { return nil }

func (p *blockingReplayPlugin) Enrich(ctx context.Context, _ *plugin.Engram, _ plugin.EnrichmentStages) (*plugin.EnrichmentResult, error) {
	close(p.entered)
	select {
	case <-p.release:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return p.result, nil
}

func TestReplayEnrichment_RejectsSupersededManualEditAndAdvancesRevisions(t *testing.T) {
	eng, cleanup := testEnv(t)
	defer cleanup()

	ctx := context.Background()
	w, err := eng.Write(ctx, &mbp.WriteRequest{
		Vault:   "default",
		Concept: "replay-cas-race",
		Content: "Content whose summary is edited manually while replay inference is in flight.",
	})
	if err != nil {
		t.Fatalf("Write: %v", err)
	}
	ws := eng.store.ResolveVaultPrefix("default")
	id, _ := storage.ParseULID(w.ID)

	bp := &blockingReplayPlugin{
		entered: make(chan struct{}),
		release: make(chan struct{}),
		result: &plugin.EnrichmentResult{
			Summary:  "stale replay summary",
			Entities: []plugin.ExtractedEntity{{Name: "ReplayEntity", Type: "service", Confidence: 0.9}},
		},
	}
	eng.SetEnrichPlugin(bp)

	replayErrCh := make(chan error, 1)
	go func() {
		_, rErr := eng.ReplayEnrichment(ctx, "default", []string{"summary", "entities"}, 10, false)
		replayErrCh <- rErr
	}()

	select {
	case <-bp.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("replay plugin never entered Enrich")
	}

	cands, _, _, err := eng.GetEnrichmentCandidates(ctx, "default", nil, storage.ULID{}, 10)
	if err != nil || len(cands) != 1 {
		t.Fatalf("GetEnrichmentCandidates = (%d, %v), want 1", len(cands), err)
	}
	inputRev := cands[0].InputRev
	rev0 := uint64(0)
	manualRes, err := eng.ApplyEnrichment(ctx, "default", &EnrichmentApplyRequest{
		ID:               w.ID,
		Summary:          "manual summary rev 1",
		StagesCompleted:  []string{"summary"},
		ExpectedInputRev: &inputRev,
		ExpectedStageRev: &rev0,
	})
	if err != nil {
		t.Fatalf("manual ApplyEnrichment during replay: %v", err)
	}
	manualUpdatedAt := manualRes.UpdatedAt

	close(bp.release)
	if err := <-replayErrCh; err != nil {
		t.Fatalf("ReplayEnrichment: %v", err)
	}

	got, err := eng.store.GetEngramUncached(ctx, ws, id)
	if err != nil {
		t.Fatalf("GetEngramUncached: %v", err)
	}
	if got.Summary != "manual summary rev 1" {
		t.Fatalf("late replay overwrote manual summary: got %q, want %q", got.Summary, "manual summary rev 1")
	}
	if !got.UpdatedAt.After(manualUpdatedAt) {
		t.Fatalf("replay entity apply did not advance UpdatedAt: before=%v after=%v", manualUpdatedAt, got.UpdatedAt)
	}

	_, revs, err := eng.store.GetDigestState(ctx, ws, id)
	if err != nil {
		t.Fatalf("GetDigestState: %v", err)
	}
	if revs.Summary != 1 {
		t.Fatalf("summary rev = %d, want 1 (manual rev preserved)", revs.Summary)
	}
	if revs.Entities != 1 {
		t.Fatalf("entities rev = %d, want 1 (non-superseded replay stage committed)", revs.Entities)
	}

	if err := eng.store.UpdateDigest(ctx, ws, id, "direct digest v2", nil, "", ""); err != nil {
		t.Fatalf("UpdateDigest: %v", err)
	}
	_, revsAfterDigest, err := eng.store.GetDigestState(ctx, ws, id)
	if err != nil {
		t.Fatalf("GetDigestState after UpdateDigest: %v", err)
	}
	if revsAfterDigest.Summary != 2 {
		t.Fatalf("UpdateDigest did not advance summary rev from 1 to 2: got %d", revsAfterDigest.Summary)
	}

	if err := eng.store.ApplyEntityStage(ctx, ws, id, storage.EntityStage{
		Records:  []storage.EntityRecord{{Name: "SecondEntity", Type: "service", Confidence: 0.8}},
		Source:   "direct:test",
		Explicit: true,
	}); err != nil {
		t.Fatalf("ApplyEntityStage: %v", err)
	}
	_, revsAfterEntity, err := eng.store.GetDigestState(ctx, ws, id)
	if err != nil {
		t.Fatalf("GetDigestState after ApplyEntityStage: %v", err)
	}
	if revsAfterEntity.Entities != 2 {
		t.Fatalf("ApplyEntityStage did not advance entities rev from 1 to 2: got %d", revsAfterEntity.Entities)
	}
}

func TestApplyEnrichment_VaultWriteAdmissionBlocksClearResurrection(t *testing.T) {
	eng, cleanup := testEnv(t)
	defer cleanup()

	ctx := context.Background()
	for _, tc := range []struct {
		name string
		req  func(id string, updatedAt time.Time) *EnrichmentApplyRequest
	}{
		{
			name: "entity-only apply",
			req: func(id string, updatedAt time.Time) *EnrichmentApplyRequest {
				return &EnrichmentApplyRequest{
					ID:                id,
					Entities:          []EnrichmentApplyEntity{{Name: "ResurrectGuard", Type: "service", Confidence: 0.9}},
					StagesCompleted:   []string{"entities"},
					ExpectedUpdatedAt: updatedAt,
				}
			},
		},
		{
			name: "empty-stage apply",
			req: func(id string, updatedAt time.Time) *EnrichmentApplyRequest {
				return &EnrichmentApplyRequest{
					ID:                id,
					StagesCompleted:   []string{"entities"},
					ExpectedUpdatedAt: updatedAt,
				}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w, err := eng.Write(ctx, &mbp.WriteRequest{
				Vault:   "default",
				Concept: "clear-race-" + tc.name,
				Content: "Memory to verify ApplyEnrichment holds vault write admission through commit.",
			})
			if err != nil {
				t.Fatalf("Write: %v", err)
			}
			ws := eng.store.ResolveVaultPrefix("default")
			id, _ := storage.ParseULID(w.ID)
			before, err := eng.store.GetEngramUncached(ctx, ws, id)
			if err != nil {
				t.Fatalf("GetEngramUncached: %v", err)
			}

			paused := make(chan struct{})
			resume := make(chan struct{})
			restore := storage.SetRMWHookForTesting(func(op string, _ [8]byte, hookID storage.ULID) {
				if op == "ApplyManualEnrichment:afterRead" && hookID == id {
					close(paused)
					<-resume
				}
			})

			applyDone := make(chan error, 1)
			go func() {
				_, aErr := eng.ApplyEnrichment(ctx, "default", tc.req(w.ID, before.UpdatedAt))
				applyDone <- aErr
			}()

			select {
			case <-paused:
			case <-time.After(2 * time.Second):
				restore()
				close(resume)
				t.Fatal("ApplyEnrichment did not reach afterRead hook")
			}

			clearErr := eng.ClearVault(ctx, "default")
			if !errors.Is(clearErr, auth.ErrVaultBusy) {
				close(resume)
				restore()
				t.Fatalf("ClearVault while ApplyEnrichment in flight = %v, want auth.ErrVaultBusy", clearErr)
			}

			close(resume)
			if err := <-applyDone; err != nil {
				restore()
				t.Fatalf("ApplyEnrichment failed after resume: %v", err)
			}
			restore()

			if err := eng.ClearVault(ctx, "default"); err != nil {
				t.Fatalf("ClearVault after ApplyEnrichment completed: %v", err)
			}
			if _, err := eng.ApplyEnrichment(ctx, "default", tc.req(w.ID, before.UpdatedAt)); err == nil {
				t.Fatal("ApplyEnrichment succeeded on cleared engram")
			}
			if got, err := eng.store.GetEngramUncached(ctx, ws, id); err == nil && got != nil {
				t.Fatalf("cleared engram was resurrected: %+v", got)
			}
		})
	}
}

func TestApplyEnrichment_VaultScopedRevisionsIsolatedAcrossClones(t *testing.T) {
	eng, cleanup := testEnv(t)
	defer cleanup()

	ctx := context.Background()
	w, err := eng.Write(ctx, &mbp.WriteRequest{
		Vault:   "source-vault",
		Concept: "clone-rev-isolation",
		Content: "Memory cloned across two vaults with independent stage revisions.",
	})
	if err != nil {
		t.Fatalf("Write: %v", err)
	}
	srcWS := eng.store.ResolveVaultPrefix("source-vault")
	id, _ := storage.ParseULID(w.ID)
	before, err := eng.store.GetEngramUncached(ctx, srcWS, id)
	if err != nil {
		t.Fatalf("GetEngramUncached: %v", err)
	}
	inputRev := enrichmentInputRev(before)

	rev0 := uint64(0)
	if _, err := eng.ApplyEnrichment(ctx, "source-vault", &EnrichmentApplyRequest{
		ID:               w.ID,
		Summary:          "shared initial summary v1",
		StagesCompleted:  []string{"summary"},
		ExpectedInputRev: &inputRev,
		ExpectedStageRev: &rev0,
	}); err != nil {
		t.Fatalf("source initial ApplyEnrichment: %v", err)
	}

	cloneWS := eng.store.ResolveVaultPrefix("clone-vault")
	if err := eng.store.WriteVaultName(cloneWS, "clone-vault"); err != nil {
		t.Fatalf("WriteVaultName clone-vault: %v", err)
	}
	if _, err := eng.store.CloneVaultData(ctx, srcWS, cloneWS, nil); err != nil {
		t.Fatalf("CloneVaultData: %v", err)
	}

	rev1 := uint64(1)
	if _, err := eng.ApplyEnrichment(ctx, "clone-vault", &EnrichmentApplyRequest{
		ID:               w.ID,
		Summary:          "clone replacement summary v2",
		StagesCompleted:  []string{"summary"},
		ExpectedInputRev: &inputRev,
		ExpectedStageRev: &rev1,
	}); err != nil {
		t.Fatalf("clone summary replacement failed: %v", err)
	}

	_, srcRevs, err := eng.store.GetDigestState(ctx, srcWS, id)
	if err != nil {
		t.Fatalf("source GetDigestState: %v", err)
	}
	if srcRevs.Summary != 1 {
		t.Fatalf("clone edit mutated source summary rev to %d, want 1", srcRevs.Summary)
	}

	if _, err := eng.ApplyEnrichment(ctx, "source-vault", &EnrichmentApplyRequest{
		ID:               w.ID,
		Summary:          "source pending revision-1 edit",
		StagesCompleted:  []string{"summary"},
		ExpectedInputRev: &inputRev,
		ExpectedStageRev: &rev1,
	}); err != nil {
		t.Fatalf("source pending revision-1 edit falsely rejected after clone edit: %v", err)
	}

	srcGot, err := eng.store.GetEngramUncached(ctx, srcWS, id)
	if err != nil {
		t.Fatalf("source GetEngramUncached: %v", err)
	}
	cloneGot, err := eng.store.GetEngramUncached(ctx, cloneWS, id)
	if err != nil {
		t.Fatalf("clone GetEngramUncached: %v", err)
	}
	if srcGot.Summary != "source pending revision-1 edit" || cloneGot.Summary != "clone replacement summary v2" {
		t.Fatalf("unexpected summaries after independent edits: src=%q clone=%q", srcGot.Summary, cloneGot.Summary)
	}
}

func TestTraverse_FiltersRelationsBeforeTop20Truncation(t *testing.T) {
	eng, cleanup := testEnv(t)
	defer cleanup()

	ctx := context.Background()
	src, err := eng.Write(ctx, &mbp.WriteRequest{
		Vault:   "default",
		Concept: "traverse-root",
		Content: "Root node with 25 strong contradicts edges and 1 weaker supports edge.",
	})
	if err != nil {
		t.Fatalf("Write root: %v", err)
	}

	for i := range 25 {
		target, err := eng.Write(ctx, &mbp.WriteRequest{
			Vault:   "default",
			Concept: fmt.Sprintf("contradict-target-%02d", i),
			Content: fmt.Sprintf("Contradict target %d.", i),
		})
		if err != nil {
			t.Fatalf("Write contradict %d: %v", i, err)
		}
		if _, err := eng.Link(ctx, &mbp.LinkRequest{
			Vault:    "default",
			SourceID: src.ID,
			TargetID: target.ID,
			RelType:  uint16(storage.RelContradicts),
			Weight:   0.9,
		}); err != nil {
			t.Fatalf("Link contradict %d: %v", i, err)
		}
	}

	supTarget, err := eng.Write(ctx, &mbp.WriteRequest{
		Vault:   "default",
		Concept: "supports-target",
		Content: "The single supports edge hidden behind 25 stronger contradicts edges.",
	})
	if err != nil {
		t.Fatalf("Write supports target: %v", err)
	}
	if _, err := eng.Link(ctx, &mbp.LinkRequest{
		Vault:    "default",
		SourceID: src.ID,
		TargetID: supTarget.ID,
		RelType:  uint16(storage.RelSupports),
		Weight:   0.5,
	}); err != nil {
		t.Fatalf("Link supports: %v", err)
	}

	assertFindsSupports := func(label string, rel string) {
		t.Helper()
		nodes, edges, err := eng.Traverse(ctx, "default", src.ID, 1, 50, false, rel)
		if err != nil {
			t.Fatalf("%s: Traverse: %v", label, err)
		}
		var foundNode, foundEdge bool
		for _, n := range nodes {
			if n.ID.String() == supTarget.ID {
				foundNode = true
			}
		}
		for _, e := range edges {
			if e.To.String() == supTarget.ID && e.RelType == storage.RelSupports {
				foundEdge = true
			}
			if e.RelType != storage.RelSupports {
				t.Fatalf("%s: unexpected non-supports edge %+v", label, e)
			}
		}
		if !foundNode || !foundEdge {
			t.Fatalf("%s: supports edge lost behind top-20 contradicts edges (foundNode=%v foundEdge=%v nodes=%d edges=%d)",
				label, foundNode, foundEdge, len(nodes), len(edges))
		}
	}

	assertFindsSupports("cold-cache scan path", "supports")

	ws := eng.store.ResolveVaultPrefix("default")
	srcULID, _ := storage.ParseULID(src.ID)
	if _, err := eng.store.GetAssociations(ctx, ws, []storage.ULID{srcULID}, 20); err != nil {
		t.Fatalf("warm truncated assocCache: %v", err)
	}
	assertFindsSupports("truncated assocCache path", "supports")
	assertFindsSupports("mixed-case relation filter", "SUPPORTS")

	if _, err := eng.store.GetAssociations(ctx, ws, []storage.ULID{srcULID}, 0); err != nil {
		t.Fatalf("warm full assocCache: %v", err)
	}
	assertFindsSupports("full assocCache path", "supports")
}
