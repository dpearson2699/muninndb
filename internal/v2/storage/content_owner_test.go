package storage

import (
	"testing"
	"time"

	"github.com/scrypster/muninndb/internal/v2/codec"
	"github.com/stretchr/testify/require"
)

func TestContentOwnerPerWindow(t *testing.T) {
	for _, order := range []string{"open first", "bounded first"} {
		t.Run(order, func(t *testing.T) {
			e := newTestEnv(t)
			submit := domainSubmit(t, e.store, e.full)
			open := RememberInput{Concept: "ferry", Content: "Pier one", DedupByContent: true}
			from := e.clock.NowUnixNano()
			until := from + int64(time.Hour)
			bounded := open
			bounded.ValidUntilNs = &until
			both := bounded
			both.ValidFromNs = &from
			windows := []RememberInput{open, bounded, both}
			if order == "bounded first" {
				windows = []RememberInput{bounded, both, open}
			}
			var ids [][16]byte
			for _, in := range windows {
				id := submit(PrepareRemember(in, e.clock)).Result.(RememberResult).ID
				require.NotContains(t, ids, id)
				ids = append(ids, id)
			}
			for i, in := range windows {
				require.Equal(t, ids[i], submit(PrepareRemember(in, e.clock)).Result.(RememberResult).ID)
				meta := RecordMetadata{State: codec.StateActive, Provenance: codec.ProvenanceRecord{Event: "copy"}}
				copied := submit(PrepareRecord(in, meta, e.clock)).Result.(RememberResult).ID
				require.NotContains(t, ids, copied)
				require.Equal(t, ids[i], submit(PrepareRemember(in, e.clock)).Result.(RememberResult).ID)
			}
		})
	}
}

func TestHistoricalContentOwner(t *testing.T) {
	for _, tc := range []struct {
		name, event string
		state       codec.LifecycleState
		expired     bool
		superseded  bool
	}{
		{"expired write", "create", codec.StateActive, true, false},
		{"expired copy", "copy", codec.StateActive, true, false},
		{"deleted copy", "copy", codec.StateSoftDeleted, false, false},
		{"superseded copy", "copy", codec.StateActive, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newTestEnv(t)
			submit := domainSubmit(t, e.store, e.full)
			in := RememberInput{Concept: "ferry", Content: "Pier one", DedupByContent: true}
			live := submit(PrepareRemember(in, e.clock)).Result.(RememberResult).ID
			old := in
			old.ID = [16]byte{1}
			if tc.expired {
				expired := e.clock.NowUnixNano() - 1
				created := expired - int64(time.Hour)
				old.CreatedAtNs = &created
				old.ValidUntilNs = &expired
			}
			meta := RecordMetadata{State: tc.state, Superseded: tc.superseded, Provenance: codec.ProvenanceRecord{Event: tc.event}}
			require.Equal(t, old.ID, submit(PrepareRecord(old, meta, e.clock)).Result.(RememberResult).ID)
			h, found, err := domainPin(t, e.store, e.read).Memories().GetHeader(old.ID)
			require.NoError(t, err)
			require.True(t, found)
			require.Equal(t, tc.state, h.State)
			if tc.expired {
				require.Equal(t, *old.ValidUntilNs, h.ValidUntilNs)
			}
			require.Equal(t, live, submit(PrepareRemember(in, e.clock)).Result.(RememberResult).ID)
			if !tc.superseded {
				submit(PrepareRestore(old.ID))
				require.Equal(t, live, submit(PrepareRemember(in, e.clock)).Result.(RememberResult).ID)
			}
		})
	}
}

func TestRestoreSupersededContentOwner(t *testing.T) {
	e := newTestEnv(t)
	submit := domainSubmit(t, e.store, e.full)
	in := RememberInput{Concept: "ferry", Content: "Pier one", DedupByContent: true}
	id := submit(PrepareRemember(in, e.clock)).Result.(RememberResult).ID
	e.clock.Advance(time.Hour)
	submit(PrepareEvolve(EvolveInput{TargetID: id, NewContent: "Pier two"}, e.clock))
	submit(PrepareRestore(id))
	require.NotEqual(t, id, submit(PrepareRemember(in, e.clock)).Result.(RememberResult).ID)
}

func TestRestoreContentOwner(t *testing.T) {
	for _, tc := range []struct {
		name      string
		supersede bool
	}{
		{"deleted copy", false},
		{"superseded incumbent", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newTestEnv(t)
			submit := domainSubmit(t, e.store, e.full)
			in := RememberInput{Concept: "ferry", Content: "Pier one", DedupByContent: true}
			meta := RecordMetadata{State: codec.StateSoftDeleted, Provenance: codec.ProvenanceRecord{Event: "copy"}}
			id := submit(PrepareRecord(in, meta, e.clock)).Result.(RememberResult).ID
			if tc.supersede {
				current := submit(PrepareRemember(in, e.clock)).Result.(RememberResult).ID
				submit(PrepareRecord(RememberInput{
					Concept: "ferry", Content: "Pier two",
					Associations: []InlineAssocInput{{TargetID: current, RelType: codec.RelSupersedes, Weight: 1}},
				}, RecordMetadata{State: codec.StateActive, Provenance: codec.ProvenanceRecord{Event: "create"}}, e.clock))
			}
			submit(PrepareRestore(id))
			require.Equal(t, id, submit(PrepareRemember(in, e.clock)).Result.(RememberResult).ID)
		})
	}
}

func TestReopenContentOwner(t *testing.T) {
	e := newTestEnv(t)
	submit := domainSubmit(t, e.store, e.full)
	in := RememberInput{Concept: "ferry", Content: "Pier one", DedupByContent: true}
	first := submit(PrepareRemember(in, e.clock)).Result.(RememberResult).ID
	e.clock.Advance(time.Hour)
	expired := e.clock.NowUnixNano()
	submit(PrepareStampValidUntil(first, &expired, false))
	second := submit(PrepareRemember(in, e.clock)).Result.(RememberResult).ID
	require.NotEqual(t, first, second)
	e.clock.Advance(time.Hour)
	expired = e.clock.NowUnixNano()
	submit(PrepareStampValidUntil(second, &expired, false))
	submit(PrepareStampValidUntil(first, nil, false))
	require.Equal(t, first, submit(PrepareRemember(in, e.clock)).Result.(RememberResult).ID)
}

func TestUnarchiveContentOwner(t *testing.T) {
	e := newTestEnv(t)
	submit := domainSubmit(t, e.store, e.full)
	in := RememberInput{Concept: "ferry", Content: "Pier one", DedupByContent: true}
	meta := RecordMetadata{State: codec.StateArchived, Provenance: codec.ProvenanceRecord{Event: "copy"}}
	id := submit(PrepareRecord(in, meta, e.clock)).Result.(RememberResult).ID
	active := codec.StateActive
	submit(PrepareUpdateMeta(MetaUpdate{ID: id, State: &active}))
	require.Equal(t, id, submit(PrepareRemember(in, e.clock)).Result.(RememberResult).ID)
}

func TestEditContentOwnerPerWindow(t *testing.T) {
	e := newTestEnv(t)
	submit := domainSubmit(t, e.store, e.full)
	remember := func(text string, from, until *int64) [16]byte {
		t.Helper()
		in := RememberInput{Concept: "ferry", Content: text, DedupByContent: true, ValidFromNs: from, ValidUntilNs: until}
		return submit(PrepareRemember(in, e.clock)).Result.(RememberResult).ID
	}
	now := e.clock.NowUnixNano()
	end := now + int64(time.Hour)
	first := remember("Pier one", nil, &end)
	second := remember("Pier two", &now, nil)
	submit(PrepareEditInput(second, 1, "ferry", "Pier one"))
	submit(PrepareEditInput(second, 2, "ferry", "Pier one"))
	require.Equal(t, first, remember("Pier one", nil, &end))
	require.Equal(t, second, remember("Pier one", &now, nil))

	third := remember("Pier three", &now, nil)
	e.clock.Advance(time.Minute)
	expired := e.clock.NowUnixNano()
	submit(PrepareStampValidUntil(third, &expired, false))
	edit, err := PrepareEditInput(third, 1, "ferry", "Pier one")
	require.NoError(t, err)
	_, err = e.store.Submit(t.Context(), e.full, edit)
	require.ErrorIs(t, err, ErrConflict)
	submit(PrepareStampValidUntil(second, &expired, false))
	submit(edit, nil)
	require.NotEqual(t, third, remember("Pier one", &now, nil))
}

func TestEditContentOwner(t *testing.T) {
	e := newTestEnv(t)
	submit := domainSubmit(t, e.store, e.full)
	in := RememberInput{Concept: "ferry", Content: "Pier one", DedupByContent: true}
	first := submit(PrepareRemember(in, e.clock)).Result.(RememberResult).ID
	other := in
	other.Content = "Pier two"
	second := submit(PrepareRemember(other, e.clock)).Result.(RememberResult).ID
	edit, err := PrepareEditInput(second, 1, in.Concept, in.Content)
	require.NoError(t, err)
	_, err = e.store.Submit(t.Context(), e.full, edit)
	require.ErrorIs(t, err, ErrConflict)
	e.clock.Advance(time.Hour)
	expired := e.clock.NowUnixNano()
	submit(PrepareStampValidUntil(second, &expired, false))
	_, err = e.store.Submit(t.Context(), e.full, edit)
	require.ErrorIs(t, err, ErrConflict)
	submit(PrepareRestore(second))
	e.clock.Advance(time.Hour)
	expired = e.clock.NowUnixNano()
	submit(PrepareStampValidUntil(first, &expired, false))
	submit(edit, nil)
	require.Equal(t, second, submit(PrepareRemember(in, e.clock)).Result.(RememberResult).ID)
	require.NotEqual(t, second, submit(PrepareRemember(other, e.clock)).Result.(RememberResult).ID)
}

func TestRestoredWindowKeepsPrimaryReplacement(t *testing.T) {
	e := newTestEnv(t)
	submit := domainSubmit(t, e.store, e.full)
	in := RememberInput{Concept: "ferry", Content: "Pier", DedupByContent: true}
	open := submit(PrepareRemember(in, e.clock)).Result.(RememberResult).ID
	epoch := int64(0)
	in.ValidFromNs = &epoch
	old := submit(PrepareRemember(in, e.clock)).Result.(RememberResult).ID
	submit(PrepareSoftDelete(open, nil))
	submit(PrepareSoftDelete(old, nil))
	live := submit(PrepareRemember(in, e.clock)).Result.(RememberResult).ID
	submit(PrepareRestore(old))
	m := domainPin(t, e.store, e.read).Memories()
	h, ok, err := m.GetHeader(old)
	require.NoError(t, err)
	require.True(t, ok)
	owner, err := m.ContentWindowOwner(h, epoch, true, e.clock.NowUnixNano())
	require.NoError(t, err)
	require.Equal(t, live, owner)
	require.Equal(t, live, submit(PrepareRemember(in, e.clock)).Result.(RememberResult).ID)
}

func TestReactivationAndEditKeepPublicContentOwner(t *testing.T) {
	e := newTestEnv(t)
	submit := domainSubmit(t, e.store, e.full)
	in := RememberInput{Concept: "ferry", Content: "Pier", DedupByContent: true}
	old := submit(PrepareRemember(in, e.clock)).Result.(RememberResult).ID
	archive, active := codec.StateArchived, codec.StateActive
	submit(PrepareUpdateMeta(MetaUpdate{ID: old, State: &archive}))
	replacement := in
	replacement.Concept = "crossing"
	live := submit(PrepareRemember(replacement, e.clock)).Result.(RememberResult).ID
	check := func() {
		t.Helper()
		owner, err := domainPin(t, e.store, e.read).Memories().PublicContentOwner(PublicContentKey(in.Content, 0, false, 0, false), e.clock.NowUnixNano())
		require.NoError(t, err)
		require.Equal(t, live, owner)
		require.Equal(t, old, submit(PrepareRemember(in, e.clock)).Result.(RememberResult).ID)
	}
	submit(PrepareUpdateMeta(MetaUpdate{ID: old, State: &active}))
	check()
	submit(PrepareEditInput(live, 1, "harbor", in.Content))
	check()
	submit(PrepareEditInput(old, 1, in.Concept, "North pier"))
	submit(PrepareEditInput(old, 2, in.Concept, in.Content))
	check()
}

func TestCopiedContentOwner(t *testing.T) {
	e := newTestEnv(t)
	submit := domainSubmit(t, e.store, e.full)
	epoch := int64(0)
	in := RememberInput{Concept: "ferry", Content: "Pier", DedupByContent: true, ValidFromNs: &epoch}
	copyRecord := func(title string, preferred [16]byte) [16]byte {
		t.Helper()
		record := in
		record.Concept = title
		meta := RecordMetadata{State: codec.StateActive, Provenance: codec.ProvenanceRecord{Event: CopyEvent}, ContentOwner: preferred}
		return submit(PrepareRecord(record, meta, e.clock)).Result.(RememberResult).ID
	}
	check := func(want [16]byte) {
		t.Helper()
		owner, err := domainPin(t, e.store, e.read).Memories().PublicContentOwner(PublicContentKey(in.Content, epoch, true, 0, false), e.clock.NowUnixNano())
		require.NoError(t, err)
		require.Equal(t, want, owner)
	}
	omitted := in
	omitted.ValidFromNs = nil
	other := submit(PrepareRemember(omitted, e.clock)).Result.(RememberResult).ID
	first := copyRecord(in.Concept, [16]byte{1})
	check([16]byte{})
	second := copyRecord("crossing", other)
	check([16]byte{})
	copyRecord("route", first)
	check(first)
	copyRecord("harbor", second)
	check(first)
	submit(PrepareHardDelete(first))
	copyRecord("landing", first)
	check([16]byte{})
	copyRecord("dock", second)
	check(second)
}

func TestRestoreKeepsUnindexedContentOwner(t *testing.T) {
	e := newTestEnv(t)
	submit := domainSubmit(t, e.store, e.full)
	in := RememberInput{ID: [16]byte{9}, Concept: "ferry", Content: "Pier", DedupByContent: true}
	old := submit(PrepareRemember(in, e.clock)).Result.(RememberResult).ID
	submit(PrepareSoftDelete(old, nil))
	meta := RecordMetadata{State: codec.StateActive, Provenance: codec.ProvenanceRecord{Event: CopyEvent}, ContentOwner: [16]byte{255}}
	in.Concept = "crossing"
	in.ID = [16]byte{3}
	submit(PrepareRecord(in, meta, e.clock))
	in.ID = [16]byte{8}
	submit(PrepareRecord(in, meta, e.clock))
	in.Concept = "ferry"
	in.ID = [16]byte{4}
	meta.SkipNativeOwner = true
	stage, err := PrepareRecord(in, meta, e.clock)
	require.NoError(t, err)
	restore, err := PrepareRestore(old)
	require.NoError(t, err)
	submit(PrepareBatch(stage, restore))
	m := domainPin(t, e.store, e.read).Memories()
	got, err := m.PublicContentOwner(PublicContentKey(in.Content, 0, false, 0, false), e.clock.NowUnixNano())
	require.NoError(t, err)
	require.Equal(t, in.ID, got)
	require.Equal(t, in.ID, submit(PrepareRemember(in, e.clock)).Result.(RememberResult).ID)
}

func TestEditKeepsUnindexedContentOwner(t *testing.T) {
	for _, tc := range []struct {
		firstTitle       string
		preferred, other [16]byte
	}{
		{"ferry", [16]byte{3}, [16]byte{2}},
		{"ship", [16]byte{2}, [16]byte{3}},
	} {
		t.Run(tc.firstTitle, func(t *testing.T) {
			e := newTestEnv(t)
			submit := domainSubmit(t, e.store, e.full)
			in := RememberInput{Concept: tc.firstTitle, Content: "Pier", DedupByContent: true}
			first := submit(PrepareRemember(in, e.clock)).Result.(RememberResult).ID
			in.Concept = "ferry"
			meta := RecordMetadata{State: codec.StateActive, Provenance: codec.ProvenanceRecord{Event: CopyEvent}}
			for _, id := range [][16]byte{{2}, {3}} {
				record := in
				record.ID = id
				submit(PrepareRecord(record, meta, e.clock))
			}
			submit(PrepareSoftDelete(first, nil))
			if tc.firstTitle == in.Concept {
				unrelated := submit(PrepareRemember(RememberInput{Concept: "boat", Content: "Dock", DedupByContent: true}, e.clock)).Result.(RememberResult).ID
				edit, err := PrepareEditInput(unrelated, 1, in.Concept, in.Content)
				require.NoError(t, err)
				_, err = e.store.Submit(t.Context(), e.full, edit)
				require.ErrorIs(t, err, ErrConflict)
			}
			submit(PrepareEditInput(tc.other, 1, in.Concept, in.Content))
			submit(PrepareEditInput(tc.preferred, 1, in.Concept, in.Content))
			submit(PrepareEditInput(tc.preferred, 2, "crossing", in.Content))
			m := domainPin(t, e.store, e.read).Memories()
			owner, err := m.PublicContentOwner(PublicContentKey(in.Content, 0, false, 0, false), e.clock.NowUnixNano())
			require.NoError(t, err)
			require.Equal(t, tc.preferred, owner)
			require.Equal(t, tc.other, submit(PrepareRemember(in, e.clock)).Result.(RememberResult).ID)
		})
	}
}

func evolveContent(t *testing.T, e *testEnv, old [16]byte, in RememberInput) [16]byte {
	t.Helper()
	submit := domainSubmit(t, e.store, e.full)
	e.clock.Advance(time.Hour)
	now := e.clock.NowUnixNano()
	in.CreatedAtNs = &now
	in.ValidFromNs = &now
	successor, err := PrepareRecord(in, RecordMetadata{State: codec.StateActive, Provenance: codec.ProvenanceRecord{Event: "evolve"}}, e.clock)
	require.NoError(t, err)
	link, err := PrepareAssociation(successor.id, old, codec.AssocEdge{RelType: codec.RelSupersedes, Weight: 1}, e.clock)
	require.NoError(t, err)
	stamp, err := PrepareStampValidUntil(old, &now, true)
	require.NoError(t, err)
	retire, err := PrepareSoftDelete(old, nil)
	require.NoError(t, err)
	submit(PrepareBatch(successor, link, stamp, retire))
	return successor.id
}

func TestEvolveKeepsPublicContentOwnerOnSameBody(t *testing.T) {
	e := newTestEnv(t)
	submit := domainSubmit(t, e.store, e.full)
	in := RememberInput{Concept: "ferry", Content: "Pier", DedupByContent: true}
	old := submit(PrepareRemember(in, e.clock)).Result.(RememberResult).ID
	meta := RecordMetadata{State: codec.StateActive, Provenance: codec.ProvenanceRecord{Event: CopyEvent}}
	submit(PrepareRecord(in, meta, e.clock))
	in.Concept = "crossing"
	successor := evolveContent(t, e, old, in)
	m := domainPin(t, e.store, e.read).Memories()
	owner, err := m.PublicContentOwner(PublicContentKey(in.Content, 0, false, 0, false), e.clock.NowUnixNano())
	require.NoError(t, err)
	require.Equal(t, successor, owner)
}

func TestEvolveKeepsUnindexedContentOwner(t *testing.T) {
	for _, title := range []string{"crossing", "ferry"} {
		t.Run(title, func(t *testing.T) {
			e := newTestEnv(t)
			submit := domainSubmit(t, e.store, e.full)
			in := RememberInput{Concept: "ferry", Content: "Pier", DedupByContent: true}
			primary := submit(PrepareRemember(in, e.clock)).Result.(RememberResult).ID
			in.Concept = title
			meta := RecordMetadata{State: codec.StateActive, Provenance: codec.ProvenanceRecord{Event: CopyEvent}}
			incumbent := submit(PrepareRecord(in, meta, e.clock)).Result.(RememberResult).ID
			submit(PrepareSoftDelete(primary, nil))
			old := submit(PrepareRemember(RememberInput{Concept: "boat", Content: "Dock", DedupByContent: true}, e.clock)).Result.(RememberResult).ID
			other := in
			other.Concept = "boat"
			next := evolveContent(t, e, old, other)
			m := domainPin(t, e.store, e.read).Memories()
			owner, err := m.PublicContentOwner(PublicContentKey(in.Content, 0, false, 0, false), e.clock.NowUnixNano())
			require.NoError(t, err)
			require.Equal(t, incumbent, owner)
			evolveContent(t, e, next, in)
			require.Equal(t, incumbent, submit(PrepareRemember(in, e.clock)).Result.(RememberResult).ID)
			successor := evolveContent(t, e, incumbent, in)
			require.Equal(t, successor, submit(PrepareRemember(in, e.clock)).Result.(RememberResult).ID)
		})
	}
}

func TestRememberKeepsUnindexedContentOwner(t *testing.T) {
	for _, title := range []string{"ferry", "boat"} {
		t.Run(title, func(t *testing.T) {
			e := newTestEnv(t)
			submit := domainSubmit(t, e.store, e.full)
			in := RememberInput{Concept: "ferry", Content: "Pier", DedupByContent: true}
			first := submit(PrepareRemember(in, e.clock)).Result.(RememberResult).ID
			meta := RecordMetadata{State: codec.StateActive, Provenance: codec.ProvenanceRecord{Event: CopyEvent}}
			survivor := submit(PrepareRecord(in, meta, e.clock)).Result.(RememberResult).ID
			submit(PrepareSoftDelete(first, nil))
			in.Concept = title
			result := submit(PrepareRemember(in, e.clock)).Result.(RememberResult)
			if title == "ferry" {
				require.Equal(t, survivor, result.ID)
				require.True(t, result.DuplicateContent)
			} else {
				require.NotEqual(t, survivor, result.ID)
				require.False(t, result.DuplicateContent)
			}
			m := domainPin(t, e.store, e.read).Memories()
			owner, err := m.PublicContentOwner(PublicContentKey(in.Content, 0, false, 0, false), e.clock.NowUnixNano())
			require.NoError(t, err)
			require.Equal(t, survivor, owner)
		})
	}
}

func TestImportContentOwnerAfterSupersession(t *testing.T) {
	e := newTestEnv(t)
	submit := domainSubmit(t, e.store, e.full)
	epoch := int64(0)
	in := RememberInput{Concept: "ferry", Content: "Pier", DedupByContent: true, ValidFromNs: &epoch}
	old := submit(PrepareRemember(in, e.clock)).Result.(RememberResult).ID
	meta := RecordMetadata{State: codec.StateActive, Provenance: codec.ProvenanceRecord{Event: CopyEvent}}
	copyID := submit(PrepareRecord(in, meta, e.clock)).Result.(RememberResult).ID
	next, err := PrepareRecord(in, meta, e.clock)
	require.NoError(t, err)
	edge := codec.AssocEdge{RelType: codec.RelSupersedes, Weight: 1, CreatedAtNs: e.clock.NowUnixNano()}
	link, err := PrepareImportAssociation(AssocRecord{SourceID: next.id, TargetID: old, Edge: edge}, e.clock)
	require.NoError(t, err)
	key := PublicContentKey(in.Content, epoch, true, 0, false)
	native := NativeContentKey(in.Concept, key)
	claim := func(key [32]byte, id [16]byte) Prepared {
		t.Helper()
		p, err := PrepareImportContentOwner(key, id)
		require.NoError(t, err)
		return p
	}
	submit(PrepareBatch(next, link,
		claim(key, [16]byte{1}), claim(native, old),
		claim(key, copyID), claim(native, next.id),
		claim(key, next.id), claim(native, copyID),
	))
	owner, err := domainPin(t, e.store, e.read).Memories().PublicContentOwner(key, e.clock.NowUnixNano())
	require.NoError(t, err)
	require.Equal(t, copyID, owner)
	require.Equal(t, next.id, submit(PrepareRemember(in, e.clock)).Result.(RememberResult).ID)
}

func TestConsolidateIntoContentOwner(t *testing.T) {
	e := newTestEnv(t)
	submit := domainSubmit(t, e.store, e.full)
	in := RememberInput{Concept: "ferry", Content: "Pier", DedupByContent: true}
	old := submit(PrepareRemember(in, e.clock)).Result.(RememberResult).ID
	meta := RecordMetadata{State: codec.StateActive, Provenance: codec.ProvenanceRecord{Event: CopyEvent}}
	survivor := submit(PrepareRecord(in, meta, e.clock)).Result.(RememberResult).ID
	submit(PrepareRecord(in, meta, e.clock))
	e.clock.Advance(time.Hour)
	now := e.clock.NowUnixNano()
	submit(PrepareConsolidateInto(domainPin(t, e.store, e.read), [][16]byte{survivor, old}, survivor, now))
	owner, err := domainPin(t, e.store, e.read).Memories().PublicContentOwner(PublicContentKey(in.Content, 0, false, 0, false), now)
	require.NoError(t, err)
	require.Equal(t, survivor, owner)
	require.Equal(t, survivor, submit(PrepareRemember(in, e.clock)).Result.(RememberResult).ID)
}

func TestSupersedeKeepsUnindexedContentOwner(t *testing.T) {
	boat, dock, ferry := [16]byte{2}, [16]byte{3}, [16]byte{4}
	for _, tc := range []struct {
		name                    string
		successor, retire, want [16]byte
		link, sameTitle         bool
	}{
		{"unrelated input", boat, dock, ferry, false, false},
		{"retired incumbent", boat, ferry, boat, false, false},
		{"preferred summary", ferry, boat, ferry, false, false},
		{"unrelated link", boat, dock, ferry, true, false},
		{"same title summary", boat, dock, ferry, false, true},
		{"same title link", boat, dock, ferry, true, true},
		{"same title replacement", boat, ferry, boat, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newTestEnv(t)
			submit := domainSubmit(t, e.store, e.full)
			in := RememberInput{Concept: "pier", Content: "Harbor", DedupByContent: true}
			first := submit(PrepareRemember(in, e.clock)).Result.(RememberResult).ID
			meta := RecordMetadata{State: codec.StateActive, Provenance: codec.ProvenanceRecord{Event: CopyEvent}}
			copyRecord := func(id [16]byte, title string) {
				t.Helper()
				if tc.sameTitle {
					title = "pier"
				}
				in.ID, in.Concept = id, title
				submit(PrepareRecord(in, meta, e.clock))
			}
			copyRecord(boat, "boat")
			copyRecord(dock, "dock")
			copyRecord(ferry, "ferry")
			submit(PrepareSoftDelete(first, nil))
			e.clock.Advance(time.Hour)
			now := e.clock.NowUnixNano()
			if tc.link {
				link, err := PrepareAssociation(tc.successor, tc.retire, codec.AssocEdge{RelType: codec.RelSupersedes, Weight: 1}, e.clock)
				require.NoError(t, err)
				stamp, err := PrepareStampValidUntil(tc.retire, &now, true)
				require.NoError(t, err)
				submit(PrepareBatch(link, stamp))
			} else {
				inputs := [][16]byte{tc.successor, tc.retire}
				submit(PrepareConsolidateInto(domainPin(t, e.store, e.read), inputs, tc.successor, now))
			}
			owner, err := domainPin(t, e.store, e.read).Memories().PublicContentOwner(PublicContentKey(in.Content, 0, false, 0, false), now)
			require.NoError(t, err)
			require.Equal(t, tc.want, owner)
			if tc.sameTitle {
				in.ID = [16]byte{}
				require.Equal(t, tc.want, submit(PrepareRemember(in, e.clock)).Result.(RememberResult).ID)
			}
		})
	}
}

func TestCopyDefersOnlyNativeContentOwner(t *testing.T) {
	for _, event := range []string{CopyEvent, CopyImplicitStartEvent} {
		t.Run(event, func(t *testing.T) {
			e := newTestEnv(t)
			submit := domainSubmit(t, e.store, e.full)
			epoch := int64(0)
			in := RememberInput{Concept: "ferry", Content: "Pier", DedupByContent: true, ValidFromNs: &epoch}
			meta := RecordMetadata{State: codec.StateActive, Provenance: codec.ProvenanceRecord{Event: event}, SkipNativeOwner: true}
			first := submit(PrepareRecord(in, meta, e.clock)).Result.(RememberResult).ID
			explicit := event == CopyEvent
			key := PublicContentKey(in.Content, epoch, explicit, 0, false)
			other := PublicContentKey(in.Content, epoch, !explicit, 0, false)
			submit(PrepareImportContentOwner(NativeContentKey(in.Concept, other), first))
			submit(PrepareImportContentOwner(NativeContentKey("boat", key), first))
			meta.SkipNativeOwner = false
			second := submit(PrepareRecord(in, meta, e.clock)).Result.(RememberResult).ID
			owner, err := domainPin(t, e.store, e.read).Memories().PublicContentOwner(key, e.clock.NowUnixNano())
			require.NoError(t, err)
			require.Equal(t, first, owner)
			if !explicit {
				in.ValidFromNs = nil
			}
			require.Equal(t, second, submit(PrepareRemember(in, e.clock)).Result.(RememberResult).ID)
		})
	}
}
