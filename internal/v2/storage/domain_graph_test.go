package storage

import (
	"errors"
	"math"
	"slices"
	"testing"
	"time"

	"github.com/scrypster/muninndb/internal/v2/codec"
	"github.com/scrypster/muninndb/internal/v2/prefix"
)

func TestDomainMemoryIndexesAndTimeline(t *testing.T) {
	e := newTestEnv(t)
	submit := domainSubmit(t, e.store, e.full)
	a, b, c := [16]byte{1}, [16]byte{2}, [16]byte{3}
	submit(PrepareUpsertEntity(InlineEntityInput{Name: "Subject", EntityType: "topic", Confidence: .7}))
	at := e.clock.NowUnixNano()
	for _, id := range [][16]byte{b, a, c} {
		submit(PrepareRemember(RememberInput{ID: id, Concept: "test", Content: "data", CreatedBy: "writer", CreatedAtNs: &at, Tags: []string{"fruit:apple", "red"}}, e.clock))
		submit(PrepareLinkEntity(id, InlineEntityInput{Name: "subject"}))
	}
	submit(PrepareUpsertRelationship(a, InlineRelationshipInput{From: "subject", Predicate: "uses", To: "tool", Confidence: .9}))
	submit(PrepareLinkEntity(a, InlineEntityInput{Name: "tool"}))
	pinned := domainPin(t, e.store, e.read)
	hash := prefix.EntityNameHash("Subject")
	if entity, ok, err := pinned.GetEntity(hash); err != nil || !ok || entity.MentionCount != 3 || entity.EntityType != "topic" {
		t.Fatal(entity, err)
	}
	if entities, err := pinned.ListEntities(2); err != nil || len(entities) != 2 {
		t.Fatal(entities, err)
	}
	if rows, err := pinned.EntityTimeline(hash, 1, 0, [16]byte{}); err != nil || len(rows) != 1 || rows[0].ID != a {
		t.Fatal(rows, err)
	}
	if rows, err := pinned.EntityTimeline(hash, 2, at, a); err != nil || len(rows) != 2 || rows[0].ID != b || rows[1].ID != c {
		t.Fatal(rows, err)
	}
	if rows, err := pinned.GetEntityClusters(1, 1); err != nil || len(rows) != 1 || rows[0].Count != 1 || rows[0].EntityB != "tool" {
		t.Fatal(rows, err)
	}
	if rows, err := pinned.GetRelationshipsForEntity(hash, 1); err != nil || len(rows) != 1 || rows[0].Predicate != "uses" {
		t.Fatal(rows, err)
	}
	if rows, err := pinned.ListByState(codec.StateActive, 1, a); err != nil || !slices.Equal(rows, [][16]byte{b}) {
		t.Fatal(rows, err)
	}
	if rows, err := pinned.ListByTag("red", 2); err != nil || !slices.Equal(rows, [][16]byte{a, b}) {
		t.Fatal(rows, err)
	}
	if rows, err := pinned.ListByCreator("writer", 2); err != nil || !slices.Equal(rows, [][16]byte{a, b}) {
		t.Fatal(rows, err)
	}
	if rows, err := pinned.ListByRawTagRange("fruit:app", 1); err != nil || !slices.Equal(rows, [][16]byte{a}) {
		t.Fatal(rows, err)
	}
	if rows, err := pinned.ListByCreatedDesc(1, b); err != nil || !slices.Equal(rows, [][16]byte{a}) {
		t.Fatal(rows, err)
	}
	submit(PrepareTouchAccess(b, at+10, math.MaxUint32))
	submit(PrepareTouchAccess(b, at+1, 1))
	trust, confidence, stability, relevance := codec.TrustVerified, float32(.75), float32(6), float32(.98)
	update, err := PrepareUpdateMeta(MetaUpdate{ID: b, Confidence: &confidence, Trust: &trust, Relevance: &relevance, Stability: &stability})
	relevance = 0
	submit(update, err)
	archived, soft, active := codec.StateArchived, codec.StateSoftDeleted, codec.StateActive
	submit(PrepareUpdateMeta(MetaUpdate{ID: a, State: &archived}))
	submit(PrepareUpdateMeta(MetaUpdate{ID: c, State: &soft}))
	v := domainPin(t, e.store, e.read)
	if rows, err := v.ListByCreatedDesc(2, [16]byte{}); err != nil || !slices.Equal(rows, [][16]byte{b, a}) {
		t.Fatal(rows, err)
	}
	if rows, err := v.EntityTimeline(hash, 10, 0, [16]byte{}); err != nil || len(rows) != 1 || rows[0].ID != b {
		t.Fatal(rows, err)
	}
	if rows, err := v.GetRelationshipsForEntity(hash, 1); err != nil || len(rows) != 0 {
		t.Fatal(rows, err)
	}
	if rows, err := v.RecentActive(3); err != nil || !slices.Equal(rows, [][16]byte{b}) {
		t.Fatal(rows, err)
	}
	if rows, err := v.ListByState(codec.StateArchived, 1, [16]byte{}); err != nil || !slices.Equal(rows, [][16]byte{a}) {
		t.Fatal(rows, err)
	}
	if stats, err := v.Stats(); err != nil || stats.Retired != 2 || stats.Total != 3 {
		t.Fatal(stats, err)
	}
	if retired, err := v.Memories().IsRetired(a); err != nil || !retired {
		t.Fatal(retired, err)
	}
	if h, ok, err := v.Memories().GetHeader(b); err != nil || !ok || h.AccessCount != math.MaxUint32 || h.LastAccessNs != at+10 || h.Confidence != confidence || h.Trust != trust || h.Stability != stability || h.Relevance != .98 || h.InputRev != 1 || h.BodyRev != 1 {
		t.Fatal(h, err)
	}
	if h, ok, err := pinned.Memories().GetHeader(b); err != nil || !ok || h.AccessCount != 0 {
		t.Fatal(h, err)
	}
	undo, err := PrepareUpdateMeta(MetaUpdate{ID: c, State: &active})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = e.store.Submit(t.Context(), e.full, undo); !errors.Is(err, ErrRestoreRequired) {
		t.Fatal(err)
	}
	submit(PrepareRestore(c))
	submit(PrepareUpdateMeta(MetaUpdate{ID: a, State: &active}))
	live := domainPin(t, e.store, e.full)
	if stats, err := live.Stats(); err != nil || stats.Retired != 0 {
		t.Fatal(stats, err)
	}
	if rows, err := live.RecentActive(3); err != nil || !slices.Equal(rows, [][16]byte{b, a, c}) {
		t.Fatal(rows, err)
	}
}

func TestDomainAssociationUpdatesAndDecay(t *testing.T) {
	e := newTestEnv(t)
	submit := domainSubmit(t, e.store, e.full)
	a, b, c := [16]byte{1}, [16]byte{2}, [16]byte{3}
	for _, id := range [][16]byte{a, b, c} {
		submit(PrepareRemember(RememberInput{ID: id, Concept: "test", Content: "data"}, e.clock))
	}
	submit(PrepareLink(LinkInput{SourceID: a, TargetID: b, RelType: codec.RelSupports, Weight: 1}, e.clock))
	key := AssociationKey{Src: a, Dst: b}
	other := AssociationKey{Src: a, Dst: c}
	updates := []AssocWeightUpdate{
		{AssociationKey: key, Weight: .5, CountDelta: 1},
		{AssociationKey: key, Weight: 1, CountDelta: 3},
		{AssociationKey: key, Weight: .8, CountDelta: 4},
		{AssociationKey: other, Weight: .4, CountDelta: 100},
	}
	res := submit(PrepareUpdateAssocWeights(updates)).Result.(AssocUpdateResult)
	if !slices.Equal(res.CollisionSkips, []int{1}) || res.Updated != 3 {
		t.Fatal(res)
	}
	v := domainPin(t, e.store, e.read)
	if rows, err := v.GetAssociations([][16]byte{a}, 2); err != nil || len(rows[a]) != 2 || rows[a][0].Edge.RelType != codec.RelSupports || rows[a][1].Edge.Weight != .8 || rows[a][1].Edge.CoActivationCount != 5 {
		t.Fatal(rows, err)
	}
	if rows, err := v.GetReverseAssociations(b, 10); err != nil || len(rows) != 2 || rows[1].Edge.Weight != .8 {
		t.Fatal(rows, err)
	}
	decay := AssocDecay{HalfLife: time.Hour, MinWeight: .04}
	e.clock.Advance(time.Hour)
	submit(PrepareDecayAssocWeights(decay))
	submit(PrepareDecayAssocWeights(decay))
	halfway := domainPin(t, e.store, e.full)
	if rows, err := halfway.GetReverseAssociations(b, 10); err != nil || len(rows) != 2 || rows[1].Edge.Weight != .4 {
		t.Fatal(rows, err)
	}
	e.clock.Advance(9 * time.Hour)
	decay.ArchiveThreshold = 10
	decay.Limit = 1
	archived := 0
	for n := 0; n < 4; n++ {
		result := submit(PrepareDecayAssocWeights(decay)).Result.(AssocDecayResult)
		archived += result.Archived
		if result.Next == (AssociationKey{}) {
			break
		}
		decay.After = result.Next
	}
	if archived != 1 {
		t.Fatal(archived)
	}
	final := domainPin(t, e.store, e.full)
	if rows, err := final.GetReverseAssociations(c, 10); err != nil || len(rows) != 0 {
		t.Fatal(rows, err)
	}
	if edge, ok, err := final.Relations().GetEdge(a, codec.RelCoActivated, b); err != nil || !ok || math.Abs(float64(edge.Weight)-.04) > 1e-6 {
		t.Fatal(edge, err)
	}
	rows, err := final.ExportAuthoritative(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, row := range rows {
		if row.Key[49] == prefix.KindAuthArchiveAssoc {
			_, src, _, dst, err := prefix.ParseArchiveAssocKey(row.Key)
			if err != nil || src != a || dst != c {
				t.Fatal(src, dst, err)
			}
			found = true
		}
	}
	if !found {
		t.Fatal("missing archive")
	}
	submit(PrepareDeleteAssociation(key))
	if rows, err := domainPin(t, e.store, e.full).GetReverseAssociations(b, 10); err != nil || len(rows) != 1 || rows[0].Edge.RelType != codec.RelSupports {
		t.Fatal(rows, err)
	}
}
