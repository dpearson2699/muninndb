package engine

import (
	"context"
	"errors"
	"testing"

	"github.com/cockroachdb/pebble"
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

	_, revs1, err := eng.store.GetDigestState(ctx, id)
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

	_, revs2, err := eng.store.GetDigestState(ctx, id)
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

	wsPrefix := eng.store.ResolveVaultPrefix("default")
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

	cancelledCtx, cancel := context.WithCancel(ctx)
	cancel()
	_, err = eng.ApplyEnrichment(cancelledCtx, "default", &EnrichmentApplyRequest{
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
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("ApplyEnrichment with cancelled ctx err = %v, want context.Canceled", err)
	}

	after, err := eng.store.GetEngram(ctx, wsPrefix, id1)
	if err != nil {
		t.Fatalf("GetEngram after: %v", err)
	}
	if after.Summary != before.Summary {
		t.Fatalf("summary partially committed on cancelled ctx: %q", after.Summary)
	}
	if !after.UpdatedAt.Equal(before.UpdatedAt) {
		t.Fatalf("UpdatedAt mutated on cancelled ctx: %v -> %v", before.UpdatedAt, after.UpdatedAt)
	}
	flags, revs, err := eng.store.GetDigestState(ctx, id1)
	if !errors.Is(err, pebble.ErrNotFound) {
		t.Fatalf("expected pebble.ErrNotFound for uncommitted digest state, got flags=%d revs=%+v err=%v", flags, revs, err)
	}
	tl, err := eng.GetEntityTimeline(ctx, "default", "GhostEntity", 10)
	if err != nil {
		t.Fatalf("GetEntityTimeline: %v", err)
	}
	if tl.Exists || len(tl.Entries) != 0 {
		t.Fatalf("entity partially committed on cancelled ctx: %+v", tl)
	}
}
