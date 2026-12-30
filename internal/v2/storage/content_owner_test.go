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
