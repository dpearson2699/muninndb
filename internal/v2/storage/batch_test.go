package storage

import (
	"crypto/sha256"
	"errors"
	"testing"

	"github.com/scrypster/muninndb/internal/v2/codec"
	"github.com/scrypster/muninndb/internal/v2/lineage"
	"github.com/scrypster/muninndb/internal/v2/policy"
	"github.com/stretchr/testify/require"
)

func TestBatchAdmissionAndScope(t *testing.T) {
	e := newTestEnv(t)
	a, err := PrepareRemember(RememberInput{Concept: "first", Content: "record"}, e.clock)
	require.NoError(t, err)
	local, err := PrepareDeleteHNSWImage([32]byte{1})
	require.NoError(t, err)
	health, err := PrepareDeleteProviderHealth([32]byte{1})
	require.NoError(t, err)
	child, err := PrepareBatch(a)
	require.NoError(t, err)
	for _, cmds := range [][]Prepared{nil, {nil}, {(*PreparedRemember)(nil)}, {child}, {PrepareClearVault(e.clock)}, {a, local}, {health, a}, {local, a}} {
		_, err = PrepareBatch(cmds...)
		require.ErrorIs(t, err, ErrInvalidRequest)
	}
	admin, err := PrepareBatch(a, PrepareDeleteVaultConfig())
	require.NoError(t, err)
	_, err = e.store.Submit(t.Context(), e.full, admin)
	require.True(t, errors.Is(err, policy.ErrPermissionDenied))
	_, err = e.store.Submit(t.Context(), e.read, child)
	require.Error(t, err)
	v := domainPin(t, e.store, e.read)
	stats, err := v.Stats()
	require.NoError(t, err)
	require.Zero(t, stats.Total)
	oversized := make([]Prepared, DefaultMaxSingleCommandBytes/int(a.estimatedBytes())+1)
	for i := range oversized {
		oversized[i] = a
	}
	_, err = PrepareBatch(oversized...)
	require.ErrorIs(t, err, ErrTooLarge)
}

func TestBatchStagedAssociationCollision(t *testing.T) {
	e := newTestEnv(t)
	a, err := PrepareRemember(RememberInput{Concept: "first", Content: "record"}, e.clock)
	require.NoError(t, err)
	b, err := PrepareRemember(RememberInput{Concept: "second", Content: "record"}, e.clock)
	require.NoError(t, err)
	link, err := PrepareLink(LinkInput{SourceID: a.id, TargetID: b.id, RelType: codec.RelSupports, Weight: .8}, e.clock)
	require.NoError(t, err)
	updates, err := PrepareUpdateAssocWeights([]AssocWeightUpdate{{AssociationKey: AssociationKey{Src: a.id, Dst: b.id, RelType: codec.RelCoActivated}, Weight: .8}})
	require.NoError(t, err)
	c := domainSubmit(t, e.store, e.full)(PrepareBatch(a, b, link, updates))
	result := c.Result.([]any)[3].(AssocUpdateResult)
	require.Equal(t, []int{0}, result.CollisionSkips)
	v := domainPin(t, e.store, e.read)
	rows, err := v.Relations().GetForward(a.id, 0)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, codec.RelSupports, rows[0].Edge.RelType)
}

func TestBatchSupersededContentOwner(t *testing.T) {
	e := newTestEnv(t)
	submit := domainSubmit(t, e.store, e.full)
	in := RememberInput{Concept: "location", Content: "Workshop upstairs", DedupByContent: true}
	original := submit(PrepareRemember(in, e.clock)).Result.(RememberResult).ID
	update, err := PrepareRecord(RememberInput{
		Concept: "location", Content: "Workshop downstairs",
		Associations: []InlineAssocInput{{TargetID: original, RelType: codec.RelSupersedes, Weight: .01}},
	}, RecordMetadata{State: codec.StateActive, Provenance: codec.ProvenanceRecord{Event: "create"}}, e.clock)
	require.NoError(t, err)
	repeat, err := PrepareRemember(in, e.clock)
	require.NoError(t, err)
	rival, err := PrepareEvolve(EvolveInput{TargetID: original, NewContent: "Workshop outside"}, e.clock)
	require.NoError(t, err)
	batch, err := PrepareBatch(update, repeat, rival)
	require.NoError(t, err)
	_, err = e.store.Submit(t.Context(), e.full, batch)
	require.ErrorIs(t, err, lineage.ErrEvolveTargetSuperseded)
	imported, err := PrepareImportAssociation(AssocRecord{
		SourceID: repeat.id, TargetID: original, Edge: codec.AssocEdge{RelType: codec.RelSupersedes, Weight: 1},
	}, e.clock)
	require.NoError(t, err)
	batch, err = PrepareBatch(update, repeat, imported)
	require.NoError(t, err)
	_, err = e.store.Submit(t.Context(), e.full, batch)
	require.ErrorIs(t, err, lineage.ErrEvolveTargetSuperseded)
	view := domainPin(t, e.store, e.read)
	stats, err := view.Stats()
	require.NoError(t, err)
	require.EqualValues(t, 1, stats.Total)
	edges, err := view.Relations().GetReverse(original, 0)
	require.NoError(t, err)
	require.Empty(t, edges)
	require.Equal(t, original, submit(PrepareRemember(in, e.clock)).Result.(RememberResult).ID)
	result := submit(PrepareBatch(update, repeat)).Result.([]any)
	require.NotEqual(t, original, result[1].(RememberResult).ID)
	current, err := IsCurrentHead(domainPin(t, e.store, e.read), original)
	require.NoError(t, err)
	require.False(t, current)
}

func TestKeyedCreateCannotReplaceAConcurrentWinner(t *testing.T) {
	e := newTestEnv(t)
	submit := domainSubmit(t, e.store, e.full)
	original := submit(PrepareRemember(RememberInput{Concept: "ferry", Content: "Pier one"}, e.clock)).Result.(RememberResult).ID
	in := RememberInput{
		Concept: "ferry", Content: "Pier two", UpsertKey: "handbook/ferry",
		Associations: []InlineAssocInput{{TargetID: original, RelType: codec.RelSupersedes, Weight: 1}},
	}
	meta := RecordMetadata{State: codec.StateActive, Provenance: codec.ProvenanceRecord{Event: "create"}}
	pending, err := PrepareRecord(in, meta, e.clock)
	require.NoError(t, err)
	in.Content = "Pier three"
	winner := submit(PrepareRecord(in, meta, e.clock)).Result.(RememberResult).ID
	_, err = e.store.Submit(t.Context(), e.full, pending)
	require.ErrorIs(t, err, ErrConflict)
	view := domainPin(t, e.store, e.read)
	owner, err := view.LookupUpsertKey(sha256.Sum256([]byte(in.UpsertKey)))
	require.NoError(t, err)
	require.Equal(t, winner, owner)
	stats, err := view.Stats()
	require.NoError(t, err)
	require.EqualValues(t, 2, stats.Total)
}

func TestSupersessionImportRequiresClock(t *testing.T) {
	a := AssocRecord{SourceID: [16]byte{1}, TargetID: [16]byte{2}}
	a.Edge.RelType = codec.RelSupersedes
	_, err := PrepareImportAssociation(a, nil)
	require.ErrorIs(t, err, ErrInvalidRequest)
}

func TestMergeRetirementRejectsReplayedTargetCreation(t *testing.T) {
	e := newTestEnv(t)
	admin := domainGrant(t, e.store, "")
	create, err := PrepareCreateVault("dest", e.clock)
	require.NoError(t, err)
	register := domainSubmit(t, e.store, admin)
	register(create, nil)
	dest := domainGrant(t, e.store, "dest")
	in := RememberInput{ID: [16]byte{1}, Concept: "berth", Content: "Pier two"}
	for _, grant := range []policy.Grant{e.admin, dest} {
		domainSubmit(t, e.store, grant)(PrepareRemember(in, e.clock))
	}
	view := domainPin(t, e.store, admin)
	retire, err := view.PrepareMergeRetirement(t.Context(), "default", "dest")
	require.NoError(t, err)
	require.NoError(t, view.Close())
	previous := domainPin(t, e.store, dest)
	read := func(v View) string {
		t.Helper()
		body, found, err := v.Memories().GetBody(in.ID)
		require.NoError(t, err)
		require.True(t, found)
		return body
	}
	require.Equal(t, in.Content, read(previous))

	domainSubmit(t, e.store, dest)(PrepareDeleteVault("dest"))
	register(create, nil)
	_, err = e.store.Submit(t.Context(), e.admin, retire)
	require.ErrorIs(t, err, ErrConflict)
	replacement := in
	replacement.Content = "Pier three"
	domainSubmit(t, e.store, dest)(PrepareRemember(replacement, e.clock))
	_, err = domainPin(t, e.store, admin).PrepareMergeRetirement(t.Context(), "default", "dest")
	require.ErrorIs(t, err, ErrConflict)
	require.Equal(t, replacement.Content, read(domainPin(t, e.store, dest)))
	require.Equal(t, in.Content, read(previous))
	require.Equal(t, in.Content, read(domainPin(t, e.store, e.read)))
}

func TestMergeRetirementAfterSharedClearAndReopen(t *testing.T) {
	var opts Options
	e := newTestEnv(t, func(o *Options) { opts = *o })
	domainSubmit(t, e.store, domainGrant(t, e.store, ""))(PrepareCreateVault("dest", e.clock))
	clearVault := PrepareClearVault(e.clock)
	id := [16]byte{1}
	for _, name := range []string{"default", "dest"} {
		domainSubmit(t, e.store, domainGrant(t, e.store, name))(clearVault, nil)
		in := RememberInput{ID: id, Concept: "berth", Content: name}
		domainSubmit(t, e.store, domainGrant(t, e.store, name))(PrepareRemember(in, e.clock))
	}
	require.NoError(t, e.store.Close())
	reopened, err := Open(opts)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, reopened.Close()) })

	read := func(name string) string {
		t.Helper()
		body, found, err := domainPin(t, reopened, domainGrant(t, reopened, name)).Memories().GetBody(id)
		require.NoError(t, err)
		require.True(t, found)
		return body
	}
	require.Equal(t, "dest", read("dest"))
	admin := domainPin(t, reopened, domainGrant(t, reopened, ""))
	_, err = admin.PrepareMergeRetirement(t.Context(), "default", "dest")
	require.ErrorIs(t, err, ErrConflict)
	require.Equal(t, "default", read("default"))
}
