package engine

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/scrypster/muninndb/internal/auth"
	"github.com/scrypster/muninndb/internal/storage"
	"github.com/scrypster/muninndb/internal/storage/v2bridge"
	"github.com/scrypster/muninndb/internal/transport/mbp"
	"github.com/scrypster/muninndb/internal/v2/codec"
	"github.com/scrypster/muninndb/internal/v2/v2test"
)

const sweepCadence = "Telemetry rows older than ninety days are purged nightly by the vacuum sweeper."
const sweepSummary = "Quarterly instrumentation compaction runs under platform ownership."

func sweepSources(h *versionHeadHarness) []string {
	return []string{h.write("cadence", sweepCadence), h.write("owner", "The platform team runs the vacuum sweeper.")}
}

func TestConsolidateRejectsInvalidInput(t *testing.T) {
	h, done := newVersionHeadHarness(t)
	defer done()
	src := sweepSources(h)
	for _, test := range []struct {
		ids  []string
		body string
	}{
		{src[:1], sweepSummary},
		{[]string{src[0], strings.ToLower(src[0])}, sweepSummary},
		{[]string{src[0], "bad"}, sweepSummary},
		{[]string{src[0], "00000000000000000000000000"}, sweepSummary},
		{src, " \t "},
	} {
		res, err := h.eng.Consolidate(h.ctx, "default", test.ids, test.body)
		if !errors.Is(err, ErrInvalidRequest) || res != nil || h.countEngrams() != 2 {
			t.Errorf("inputs %q, body %q returned %+v, %v, records %d", test.ids, test.body, res, err, h.countEngrams())
		}
	}
}

func TestConsolidateReportsEachRefusalOnceUnlessPartial(t *testing.T) {
	h, done := newVersionHeadHarness(t)
	defer done()
	ids := make([]string, 50)
	for i := range ids {
		ids[i] = fmt.Sprintf("%026d", i+1)
	}
	res, err := h.eng.Consolidate(h.ctx, "default", ids, sweepSummary)
	if res != nil || !errors.Is(err, ErrInvalidID) || strings.Count(err.Error(), ErrInvalidID.Error()) != 1 {
		t.Fatalf("all missing: result %+v, error %v", res, err)
	}
	ids[0] = h.write("cadence", sweepCadence)
	res, err = h.eng.Consolidate(h.ctx, "default", ids, sweepSummary)
	if err != nil || len(res.Archived) != 1 || res.Archived[0] != ids[0] || len(res.Warnings) != len(ids)-1 {
		t.Fatalf("partial: result %+v, error %v", res, err)
	}
	warnings := strings.Join(res.Warnings, "\n")
	for _, id := range ids[1:] {
		if !strings.Contains(warnings, id) {
			t.Errorf("no warning for missing source %s", id)
		}
	}
}

func TestConsolidateIgnoresUnrelatedIdenticalBody(t *testing.T) {
	h, done := newVersionHeadHarness(t)
	defer done()
	src := sweepSources(h)
	unrelated := h.write("independent", sweepSummary)
	before := h.engram(unrelated)
	res, err := h.eng.Consolidate(h.ctx, "default", src, sweepSummary)
	if err != nil {
		t.Fatal(err)
	}
	after := h.engram(unrelated)
	if res.MergedID == before.ID || len(res.Archived) != 2 || before.AccessCount != after.AccessCount || after.State != storage.StateActive {
		t.Fatalf("unrelated %s accesses %d to %d, state %v, result %+v", unrelated, before.AccessCount, after.AccessCount, after.State, res)
	}
	if got := ids(h.recall(retentionQuery)); len(got) == 0 || got[0] != res.MergedID.String() {
		t.Fatalf("source wording reached %v, want %s", got, res.MergedID)
	}
}

func TestConsolidateRollsBackOnLastEdgeConflict(t *testing.T) {
	h, done := newVersionHeadHarness(t)
	defer done()
	src := append(sweepSources(h), h.write("backups", "Backups run weekly."))
	_, err := h.eng.Link(h.ctx, &mbp.LinkRequest{Vault: "default", SourceID: src[0], TargetID: src[2], RelType: uint16(storage.RelSupports), Weight: 1})
	if err != nil {
		t.Fatal(err)
	}
	before := h.engram(src[0])
	res, err := h.eng.Consolidate(h.ctx, "default", src, sweepCadence)
	if !errors.Is(err, storage.ErrAssocRelTypeCollision) || res != nil || h.engram(src[0]).AccessCount != before.AccessCount {
		t.Errorf("collision returned %+v, %v, survivor accesses %d to %d", res, err, before.AccessCount, h.engram(src[0]).AccessCount)
	}
	for _, id := range src[1:] {
		if row := h.engram(id); row.State != storage.StateActive || !row.ValidUntil.IsZero() || len(h.successors(id)) != 0 {
			t.Errorf("source %s changed to %v, until %v, successors %v", id, row.State, row.ValidUntil, h.successors(id))
		}
	}
	links, err := h.eng.store.GetAssociations(h.ctx, h.ws, []storage.ULID{before.ID}, 0)
	edges := links[before.ID]
	if err != nil || len(edges) != 1 || edges[0].RelType != storage.RelSupports || edges[0].TargetID != h.mustParse(src[2]) {
		t.Fatalf("existing edges changed: %v, %v", edges, err)
	}
}

type consolidationReadFailure struct {
	*v2bridge.Store
	broken storage.ULID
}

func (s *consolidationReadFailure) GetEngram(ctx context.Context, ws [8]byte, id storage.ULID) (*storage.Engram, error) {
	if id == s.broken {
		return nil, codec.ErrMalformedPayload
	}
	return s.Store.GetEngram(ctx, ws, id)
}

func TestConsolidateAbortsOnReadFailure(t *testing.T) {
	fault := &consolidationReadFailure{}
	eng, store, done := testEnvWithEngineStore(t, v2test.New(t), func(s *v2bridge.Store) storage.EngineStore {
		fault.Store = s
		return fault
	})
	defer done()
	h := &versionHeadHarness{eng: eng, t: t, ctx: t.Context(), ws: store.ResolveVaultPrefix("default")}
	src := sweepSources(h)
	eng.WaitWriteTimeIdle()
	fault.broken = h.mustParse(src[0])
	res, err := eng.Consolidate(h.ctx, "default", src, sweepSummary)
	if !errors.Is(err, codec.ErrMalformedPayload) || res != nil || h.countEngrams() != 2 || h.engram(src[1]).State != storage.StateActive {
		t.Fatalf("read failure returned %+v, %v, records %d, second source %v", res, err, h.countEngrams(), h.engram(src[1]).State)
	}
}

func TestConsolidatePublishesCompleteHistoryBeforeWriteHook(t *testing.T) {
	h, done := newVersionHeadHarness(t)
	defer done()
	src := sweepSources(h)
	ctx, cancel := context.WithCancel(h.ctx)
	defer cancel()
	var observed []string
	h.eng.SetOnWrite(func() {
		cancel()
		observed = h.successors(src[1])
	})
	res, err := h.eng.Consolidate(ctx, "default", src, sweepSummary)
	if err != nil || len(observed) != 1 || observed[0] != res.MergedID.String() || len(res.Archived) != 2 {
		t.Fatalf("hook saw %v, merge returned %+v, %v", observed, res, err)
	}
}

func TestConsolidateSingleReplacementInstant(t *testing.T) {
	h, done := newVersionHeadHarness(t)
	defer done()
	future := time.Date(2100, 1, 1, 0, 0, 0, 0, time.UTC)
	first, err := h.eng.Write(h.ctx, &mbp.WriteRequest{Vault: "default", Concept: "cadence", Content: sweepCadence, MemoryType: uint8(storage.TypeDecision), TypeLabel: "maintenance", ValidUntil: &future})
	if err != nil {
		t.Fatal(err)
	}
	second := h.write("owner", "The platform team runs the vacuum sweeper.")
	src := []string{first.ID, second}
	for i := 2; i < 50; i++ {
		src = append(src, h.write("audit", fmt.Sprintf("Monthly audit report %d", i)))
	}
	res, err := h.eng.Consolidate(h.ctx, "default", src, sweepCadence+" Ownership changed.")
	if err != nil || len(res.Archived) != 50 || len(res.Warnings) != 0 {
		t.Fatalf("merge: %+v, %v", res, err)
	}
	id := res.MergedID.String()
	merged := h.engram(id)
	at := merged.CreatedAt
	if merged.Importance != 0 || merged.DedupMode != storage.DedupIndependent || merged.MemoryType != storage.TypeFact || merged.TypeLabel != "" {
		t.Fatalf("unexpected importance %g, ownership %v or type %v/%q", merged.Importance, merged.DedupMode, merged.MemoryType, merged.TypeLabel)
	}
	for _, input := range src {
		row := h.engram(input)
		if !row.ValidUntil.Equal(at) || !row.ValidUntil.After(row.EffectiveValidFrom()) {
			t.Fatalf("source %s interval [%v,%v) merged at %v", input, row.EffectiveValidFrom(), row.ValidUntil, at)
		}
	}
	before := at.Add(-time.Nanosecond)
	for _, tc := range []struct {
		when         time.Time
		want, absent string
	}{{before, first.ID, id}, {at, id, first.ID}} {
		got := h.recall(retentionQuery, func(req *mbp.ActivateRequest) { req.AsOf = &tc.when })
		if itemByID(got, tc.want) == nil || itemByID(got, tc.absent) != nil {
			t.Fatalf("at %v got %v, want %s without %s", tc.when, ids(got), tc.want, tc.absent)
		}
	}
}

func TestConsolidateLeavesFutureAndHistoricalInputsIntact(t *testing.T) {
	h, done := newVersionHeadHarness(t)
	defer done()
	current := h.write("current", sweepCadence)
	past := time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)
	future := time.Date(2100, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, req := range []*mbp.WriteRequest{
		{Vault: "default", Concept: "scheduled", Content: "Scheduled future rotation", ValidFrom: &future},
		{Vault: "default", Concept: "history", Content: "Prior maintenance rota", CreatedAt: &past, ValidUntil: ptr(past.Add(time.Hour))},
	} {
		w, err := h.eng.Write(h.ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		before := h.engram(w.ID)
		res, err := h.eng.Consolidate(h.ctx, "default", []string{current, w.ID}, sweepCadence)
		after := h.engram(w.ID)
		if err == nil || res != nil || after.State != before.State || after.ValidUntil != before.ValidUntil || len(h.successors(w.ID)) != 0 {
			t.Fatalf("ineligible input %s returned %+v, %v, state %v until %v", w.ID, res, err, after.State, after.ValidUntil)
		}
	}
}

func TestConsolidateRestoredPredecessorsCannotFork(t *testing.T) {
	h, done := newVersionHeadHarness(t)
	defer done()
	a, b, head := seedConsolidation(h)
	if _, err := h.eng.Forget(h.ctx, &mbp.ForgetRequest{Vault: "default", ID: head, Hard: true}); err != nil {
		t.Fatal(err)
	}
	for _, src := range []string{a, b} {
		if _, err := h.eng.Restore(h.ctx, "default", src); err != nil {
			t.Fatal(err)
		}
	}
	res, err := h.eng.Consolidate(h.ctx, "default", []string{a, b}, sweepSummary)
	if !errors.Is(err, ErrEvolveTargetSuperseded) || res != nil || h.countEngrams() != 2 {
		t.Fatalf("stale merge returned %+v, %v, records %d", res, err, h.countEngrams())
	}
}

func TestConsolidatePreservesUntrustedVisibility(t *testing.T) {
	eng, settings, store, done := testEnvWithAuth(t)
	defer done()
	h := &versionHeadHarness{eng: eng, t: t, ctx: t.Context(), ws: store.ResolveVaultPrefix("default")}
	if err := settings.SetVaultConfig(auth.VaultConfig{Name: "default", Public: true, Plasticity: &auth.PlasticityConfig{ExcludeUntrusted: ptr(true)}}); err != nil {
		t.Fatal(err)
	}
	first, err := eng.Write(h.ctx, &mbp.WriteRequest{Vault: "default", Concept: "cadence", Content: sweepCadence, Trust: "untrusted"})
	if err != nil {
		t.Fatal(err)
	}
	other := h.write("operations", "The platform team runs backups.")
	res, err := eng.Consolidate(h.ctx, "default", []string{first.ID, other}, sweepSummary)
	if err != nil {
		t.Fatal(err)
	}
	for _, query := range []string{retentionQuery, "quarterly instrumentation compaction"} {
		if got := h.recall(query); itemByID(got, res.MergedID.String()) != nil {
			t.Fatalf("untrusted summary visible for %q: %v", query, ids(got))
		}
	}
}
