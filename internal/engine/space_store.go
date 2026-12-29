package engine

import (
	"context"
	"encoding/binary"
	"errors"
	"math"
	"sort"
	"time"

	"github.com/cockroachdb/pebble"
	"github.com/scrypster/muninndb/internal/storage"
	"github.com/scrypster/muninndb/internal/storage/erf"
	"github.com/scrypster/muninndb/internal/storage/keys"
	"github.com/scrypster/muninndb/internal/v2/spaces"
	"github.com/vmihailenco/msgpack/v5"
)

type spacePersistence interface {
	get([]byte) ([]byte, error)
	prefix([]byte) (*pebble.Iterator, error)
	newBatch() *pebble.Batch
	commitVault([8]byte, string, *pebble.Batch) error
}

type pebbleSpaces struct {
	db    *pebble.DB
	store *storage.PebbleStore
}

func (p pebbleSpaces) get(key []byte) ([]byte, error) {
	return storage.Get(p.db, key)
}

func (p pebbleSpaces) prefix(key []byte) (*pebble.Iterator, error) {
	return storage.PrefixIterator(p.db, key)
}

func (p pebbleSpaces) newBatch() *pebble.Batch {
	return p.db.NewBatch()
}

func (p pebbleSpaces) commitVault(ws [8]byte, name string, batch *pebble.Batch) error {
	return p.store.CommitVaultRegistration(ws, name, batch)
}

type spaceManifest struct {
	State            spaces.State
	Specs            map[spaces.SpaceID]spaces.SpaceSpec
	Frozen           map[spaces.SpaceID]time.Time
	Configured       map[spaces.SpaceID]spaces.SpaceID
	RolledBackFrom   spaces.SpaceID
	Total, Completed int
	SampleRev        uint64
	Legacy           bool
	RepairMissing    bool
}

func (m spaceManifest) matches(spec spaces.SpaceSpec) bool {
	id, err := spec.ID()
	return err == nil && m.Configured[m.State.Active.ID] == id
}

func manifestKey(ws [8]byte) []byte { return append(keys.EmbedModelKey(ws), 's') }
func vectorPrefix(ws [8]byte, id spaces.SpaceID) []byte {
	return append(append(keys.EmbedModelKey(ws), 'v'), id[:]...)
}

func callerKey(ws [8]byte, id storage.ULID) []byte {
	return append(append(keys.EmbedModelKey(ws), 'a'), id[:]...)
}

func (s *semanticEngine) manifest(ws [8]byte) (spaceManifest, error) {
	var m spaceManifest
	raw, err := s.persistence.get(manifestKey(ws))
	if err != nil {
		return m, err
	}
	if raw == nil {
		m.Specs = make(map[spaces.SpaceID]spaces.SpaceSpec)
		m.Frozen = make(map[spaces.SpaceID]time.Time)
		m.Configured = make(map[spaces.SpaceID]spaces.SpaceID)
		return m, nil
	}
	if err := msgpack.Unmarshal(raw, &m); err != nil {
		return m, err
	}
	for _, space := range []spaces.Space{m.State.Active, m.State.Desired, m.State.Previous} {
		if space.ID == (spaces.SpaceID{}) {
			continue
		}
		spec := m.Specs[space.ID]
		id, err := spec.ID()
		if err != nil || id != space.ID || space.Dim != spec.Dim {
			return m, errors.New("invalid persisted embedding space")
		}
	}
	return m, nil
}

func (s *semanticEngine) commit(ctx context.Context, name string, ws [8]byte, batch *pebble.Batch) error {
	if err := s.writable(ctx); err != nil {
		return err
	}
	if !s.engine.store.VaultNameExists(name) {
		return ErrVaultNotFound
	}
	return s.persistence.commitVault(ws, name, batch)
}

type spaceBatch struct {
	spaceManifest
	name     string
	ws       [8]byte
	ids      []string
	rows     map[string]*storage.Engram
	vectors  map[spaces.SpaceID]map[string]spaces.Vector
	jobs     map[string]spaces.SpaceObligation
	ready    spaces.SpaceID
	revision uint64
	deleted  []spaces.SpaceID
}

func newSpaceBatch(name string, ws [8]byte, m spaceManifest) *spaceBatch {
	return &spaceBatch{
		spaceManifest: m,
		name:          name,
		ws:            ws,
		rows:          make(map[string]*storage.Engram),
		vectors:       make(map[spaces.SpaceID]map[string]spaces.Vector),
		jobs:          make(map[string]spaces.SpaceObligation),
	}
}

func (b *spaceBatch) Vault() string               { return b.name }
func (b *spaceBatch) State() spaces.State         { return b.spaceManifest.State }
func (b *spaceBatch) SetState(state spaces.State) { b.spaceManifest.State = state }
func (b *spaceBatch) SearchRevision() uint64      { return b.revision }
func (b *spaceBatch) SearchableAfter(cursor string, limit int) ([]string, error) {
	i := sort.Search(len(b.ids), func(i int) bool { return b.ids[i] > cursor })
	return b.ids[i:min(i+limit, len(b.ids))], nil
}

func (b *spaceBatch) SearchableRevision(id string) (uint64, bool) {
	eng, ok := b.rows[id]
	if !ok {
		return 0, false
	}
	hash := storage.EnrichmentInputHash(eng)
	return binary.BigEndian.Uint64(hash[:]), true
}

func (b *spaceBatch) Vector(space spaces.SpaceID, id string) (spaces.Vector, bool) {
	v, ok := b.vectors[space][id]
	return v, ok
}

func (b *spaceBatch) PutVector(space spaces.SpaceID, id string, v spaces.Vector) {
	if b.vectors[space] == nil {
		b.vectors[space] = make(map[string]spaces.Vector)
	}
	b.vectors[space][id] = v
}

func (b *spaceBatch) PutSpec(id spaces.SpaceID, spec spaces.SpaceSpec) { b.Specs[id] = spec }
func (b *spaceBatch) PutObligation(job spaces.SpaceObligation)         { b.jobs[job.ID] = job }
func (b *spaceBatch) ClearObligation(space spaces.SpaceID, id string) {
	if b.jobs[id].SpaceID == space {
		delete(b.jobs, id)
	}
}

func (b *spaceBatch) ClearObligations(space spaces.SpaceID) {
	for id := range b.jobs {
		b.ClearObligation(space, id)
	}
}

func (b *spaceBatch) Remaining(space spaces.SpaceID) uint64 {
	var count uint64
	for _, j := range b.jobs {
		if j.SpaceID == space {
			count++
		}
	}
	return count
}

func (b *spaceBatch) IndexReady(id spaces.SpaceID) bool {
	return id != (spaces.SpaceID{}) && id == b.ready
}

func (b *spaceBatch) Freeze(id spaces.SpaceID, until time.Time) { b.Frozen[id] = until }
func (b *spaceBatch) FrozenUntil(id spaces.SpaceID) (time.Time, bool) {
	t, ok := b.Frozen[id]
	return t, ok
}

func (b *spaceBatch) Thaw(id spaces.SpaceID) { delete(b.Frozen, id) }
func (b *spaceBatch) DeleteSpaceRange(id spaces.SpaceID) {
	b.deleted = append(b.deleted, id)
	delete(b.Frozen, id)
	delete(b.Specs, id)
	delete(b.Configured, id)
	delete(b.vectors, id)
	b.ClearObligations(id)
}

func (s *semanticEngine) save(ctx context.Context, b *spaceBatch, batch *pebble.Batch) error {
	for _, id := range b.deleted {
		prefix := vectorPrefix(b.ws, id)
		if err := batch.DeleteRange(prefix, keys.PrefixUpperBound(prefix), nil); err != nil {
			return err
		}
		if err := batch.Delete(calibrationKey(b.ws, id), nil); err != nil {
			return err
		}
	}
	raw, err := msgpack.Marshal(b.spaceManifest)
	if err != nil {
		return err
	}
	if err := batch.Set(manifestKey(b.ws), raw, nil); err != nil {
		return err
	}
	if err := s.commit(ctx, b.name, b.ws, batch); err != nil {
		return err
	}
	b.deleted = nil
	return nil
}

func (s *semanticEngine) checkpoint(ctx context.Context, b *spaceBatch, ids []string) error {
	batch := s.persistence.newBatch()
	defer batch.Close()
	target := b.State().Desired.ID
	for _, id := range ids {
		v := b.vectors[target][id]
		raw, err := msgpack.Marshal(v)
		if err != nil {
			return err
		}
		if err := batch.Set(append(vectorPrefix(b.ws, target), id...), raw, nil); err != nil {
			return err
		}
	}
	return s.save(ctx, b, batch)
}

func (s *semanticEngine) readVectors(b *spaceBatch, id spaces.SpaceID) error {
	prefix := vectorPrefix(b.ws, id)
	it, err := s.persistence.prefix(prefix)
	if err != nil {
		return err
	}
	defer it.Close()
	for it.First(); it.Valid(); it.Next() {
		key := string(it.Key()[len(prefix):])
		raw, err := it.ValueAndErr()
		if err != nil {
			return err
		}
		var v spaces.Vector
		if err := msgpack.Unmarshal(raw, &v); err != nil {
			return err
		}
		if err := spaces.ValidateVector(b.Specs[id].Dim, v.Values); err != nil {
			return err
		}
		b.PutVector(id, key, v)
	}
	return it.Error()
}

func (s *semanticEngine) scan(ctx context.Context, b *spaceBatch) error {
	b.revision = s.vault(b.ws).revision.Load()
	b.ids = nil
	clear(b.rows)
	return s.engine.store.ScanEngrams(ctx, b.ws, func(eng *storage.Engram) error {
		if eng.State == storage.StateSoftDeleted {
			return nil
		}
		id := eng.ID.String()
		b.ids = append(b.ids, id)
		b.rows[id] = eng
		return nil
	})
}

func (s *semanticEngine) currentVector(b *spaceBatch, id string) (spaces.Vector, error) {
	row := b.rows[id]
	rev, _ := b.SearchableRevision(id)
	v := spaces.Vector{Origin: spaces.Generated, InputRev: rev, Values: row.Embedding}
	raw, err := s.persistence.get(keys.HNSWNodeKey(b.ws, row.ID, 0xff))
	if err != nil {
		return v, err
	}
	if len(raw) > 0 {
		if len(raw)%4 != 0 {
			return v, errors.New("malformed stored embedding")
		}
		v.Values = make([]float32, len(raw)/4)
		for i := range v.Values {
			v.Values[i] = math.Float32frombits(binary.BigEndian.Uint32(raw[4*i:]))
		}
	}
	marker, err := s.persistence.get(callerKey(b.ws, row.ID))
	if marker != nil {
		v.Origin = spaces.Caller
	}
	if b.State().Active.ID == (spaces.SpaceID{}) && marker == nil {
		v.Origin = spaces.LegacyUnattributed
	}
	return v, err
}

func (s *semanticEngine) materialize(ctx context.Context, b *spaceBatch, target spaces.SpaceID, batch *pebble.Batch) error {
	for _, prefix := range [][]byte{keys.HNSWNodeKey(b.ws, [16]byte{}, 0)[:9], keys.EmbeddingKey(b.ws, [16]byte{})[:9], callerKey(b.ws, storage.ULID{})[:10]} {
		if err := batch.DeleteRange(prefix, keys.PrefixUpperBound(prefix), nil); err != nil {
			return err
		}
	}
	for _, id := range b.ids {
		if err := ctx.Err(); err != nil {
			return err
		}
		old, err := s.currentVector(b, id)
		if err != nil {
			return err
		}
		if len(old.Values) > 0 {
			raw, err := msgpack.Marshal(old)
			if err != nil {
				return err
			}
			if err := batch.Set(append(vectorPrefix(b.ws, b.State().Active.ID), id...), raw, nil); err != nil {
				return err
			}
		}
		next, ok := b.Vector(target, id)
		if !ok || next.InputRev != old.InputRev {
			continue
		}
		row := b.rows[id]
		if next.Origin == spaces.Caller {
			if err := batch.Set(callerKey(b.ws, row.ID), []byte{1}, nil); err != nil {
				return err
			}
		}
		vec := next.Values
		encoded := make([]byte, len(vec)*4)
		for i, value := range vec {
			binary.BigEndian.PutUint32(encoded[i*4:], math.Float32bits(value))
		}
		if err := batch.Set(keys.HNSWNodeKey(b.ws, row.ID, 0xff), encoded, nil); err != nil {
			return err
		}
		if err := batch.Set(keys.EmbeddingKey(b.ws, row.ID), erf.EncodeQuantizedEmbedding(vec), nil); err != nil {
			return err
		}
	}
	prefix := vectorPrefix(b.ws, target)
	if err := batch.DeleteRange(prefix, keys.PrefixUpperBound(prefix), nil); err != nil {
		return err
	}
	return batch.Set(keys.EmbedModelKey(b.ws), []byte(b.Specs[target].Model), nil)
}
