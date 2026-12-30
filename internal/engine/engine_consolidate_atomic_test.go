package engine

import (
	"context"
	"errors"
	"strings"
	"testing"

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
