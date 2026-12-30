package v2bridge

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/scrypster/muninndb/internal/prefix"
	"github.com/scrypster/muninndb/internal/storage"
	"github.com/scrypster/muninndb/internal/storage/erf"
	"github.com/scrypster/muninndb/internal/storage/keys"
	"github.com/scrypster/muninndb/internal/v2/codec"
	"github.com/scrypster/muninndb/internal/v2/policy"
	"github.com/scrypster/muninndb/internal/v2/spaces"
	v2 "github.com/scrypster/muninndb/internal/v2/storage"
	"github.com/vmihailenco/msgpack/v5"
)

type transferRecord struct {
	implicitStart bool
	memory        *storage.Engram
	stages        []codec.DigestState
	upsert        *transferredUpsert
	edges         []v2.AssocRecord
	incoming      []v2.AssocRecord
	ordinals      []codec.Ordinal
	entities      []v2.InlineEntityInput
	relationships []v2.InlineRelationshipInput
}

type transferredUpsert struct {
	hash    [32]byte
	current bool
}

const formerUpsertMarker = 'f'

func transferUpsert(v v2.View, h *codec.HeaderV2) (*transferredUpsert, error) {
	if !h.HasOwnerHash || (h.Ownership != codec.OwnershipUpsert && h.Ownership != codec.OwnershipFormer) {
		return nil, nil
	}
	u := &transferredUpsert{hash: h.OwnerHash}
	if h.Ownership == codec.OwnershipUpsert {
		owner, err := v.LookupUpsertKey(h.OwnerHash)
		if err != nil {
			return nil, err
		}
		u.current = owner == h.ID
	}
	return u, nil
}

type transfer struct {
	source   string
	episodes v2.View
	space    codec.SpaceSpec
	ids      []id
	owners   map[[32]byte]id
	read     func(id) (*transferRecord, error)
	edges    func(id) ([]v2.AssocRecord, error)
	ordinals func([16]byte) ([]codec.Ordinal, error)
}

func transferEngram(v v2.View, key id) (*transferRecord, *codec.HeaderV2, error) {
	e, err := readEngram(v, key)
	if err != nil {
		return nil, nil, err
	}
	h, ok, err := v.Memories().GetHeader(key)
	if err != nil {
		return nil, nil, err
	}
	if !ok || e == nil {
		return nil, nil, v2.ErrNotFound
	}
	r := &transferRecord{memory: e}
	_, explicit, err := v.Memories().ContentValidFrom(h, e.Content)
	if err != nil {
		return nil, nil, err
	}
	if !explicit && h.HasValidFrom() {
		if e.ValidFrom.Equal(e.CreatedAt) {
			e.ValidFrom = time.Time{}
		} else {
			r.implicitStart = true
		}
	}
	return r, h, nil
}

func pinnedTransfer(ctx context.Context, v v2.View, nowNs int64) (transfer, error) {
	var t transfer
	var err error
	t.ids, err = allIDs(v)
	if err != nil {
		return t, err
	}
	slices.SortFunc(t.ids, storage.CompareULIDs)
	owners, err := contentOwners(ctx, v, nowNs, nil, nil)
	if err != nil {
		return t, err
	}
	t.owners = owners.byKey
	ptr, ok, err := v.ActiveSpacePtr()
	if err != nil {
		return t, err
	}
	if ok && ptr.HasServing {
		t.space, ok, err = v.Vectors().GetSpaceSpec(ptr.ServingSpaceID)
		if err != nil {
			return t, err
		}
		if !ok || t.space.IsDimensionStub() {
			return t, v2.ErrNotFound
		}
	}
	t.edges = func(key id) ([]v2.AssocRecord, error) { return v.Relations().GetForward(key, 0) }
	t.ordinals = v.ListOrdinals
	t.read = func(key id) (*transferRecord, error) {
		r, h, err := transferEngram(v, key)
		if err != nil {
			return nil, err
		}
		e := r.memory
		r.edges, err = t.edges(key)
		if err != nil {
			return nil, err
		}
		r.incoming, err = v.Relations().GetReverse(key, 0)
		if err != nil {
			return nil, err
		}
		for bit := uint8(1); bit != 0; bit <<= 1 {
			row, found, err := v.Memories().GetDigestState(key, bit, [32]byte{})
			if err != nil {
				return nil, err
			}
			if found && row.InputRev == h.InputRev && row.Status == codec.DigestStatusApplied {
				r.stages = append(r.stages, row)
			}
		}
		r.upsert, err = transferUpsert(v, h)
		if err != nil {
			return nil, err
		}
		if t.space.Dim > 0 {
			vec, ok, err := v.Vectors().GetVector(ptr.ServingSpaceID, key)
			if err != nil {
				return nil, err
			}
			if ok && vec.InputRev == h.InputRev && vec.Origin != codec.VectorOriginLegacyUnattributed {
				e.Embedding = vec.ToFloat32()
				e.CallerVector = vec.Origin == codec.VectorOriginCaller
			}
		}
		names, err := v.Entities().ListMentions(key)
		if err != nil {
			return nil, err
		}
		for _, name := range names {
			entity, ok, err := v.Entities().GetEntity(name)
			if err != nil {
				return nil, err
			}
			if !ok {
				entity.Name = name
			}
			r.entities = append(r.entities, v2.InlineEntityInput{Name: displayName(entity), Source: entity.Source, State: entity.State, MergedInto: entity.MergedInto, EntityType: entity.EntityType, Confidence: entity.Confidence})
		}
		rels, err := v.Entities().ListRelationships(key)
		if err != nil {
			return nil, err
		}
		for _, rel := range rels {
			r.relationships = append(r.relationships, v2.InlineRelationshipInput{Source: rel.Source, From: rel.From, To: rel.To, Predicate: rel.Predicate, Confidence: rel.Confidence})
		}
		return r, nil
	}
	return t, nil
}

func (s *Store) CloneVaultData(ctx context.Context, source, target [8]byte, onCopy func(int64)) (int64, error) {
	return s.copyVault(ctx, source, target, false, onCopy)
}

func (s *Store) MergeVaultData(ctx context.Context, source, target [8]byte, onCopy func(int64)) (int64, error) {
	return s.copyVault(ctx, source, target, true, onCopy)
}

func (s *Store) copyVault(ctx context.Context, source, target [8]byte, merge bool, onCopy func(int64)) (int64, error) {
	if source == target {
		return 0, v2.ErrInvalidRequest
	}
	v, err := s.Pin(ctx, source)
	if err != nil {
		return 0, err
	}
	defer v.Close()
	t, err := pinnedTransfer(ctx, v, s.clock.NowUnixNano())
	if err != nil {
		return 0, err
	}
	t.episodes = v
	t.source = fmt.Sprintf("vault %x", v.Stamp().IncarnationID)
	result, err := s.receive(ctx, target, t, merge, false, onCopy)
	return result.EngramCount, err
}

func (t *transfer) identity(reset bool) string {
	h := sha256.New()
	fmt.Fprintf(h, "%s/%t/", t.source, reset)
	for _, key := range t.ids {
		h.Write(key[:])
	}
	return fmt.Sprintf("%x", h.Sum(nil))
}

func (s *Store) receive(ctx context.Context, ws [8]byte, t transfer, merge, reset bool, onCopy func(int64)) (*storage.ExportResult, error) {
	result := &storage.ExportResult{}
	grant, err := s.resolve(ctx, ws, policy.OpMutate, true)
	if err != nil {
		return result, err
	}
	target, err := s.backend.Pin(ctx, grant)
	if err != nil {
		return result, err
	}
	defer target.Close()
	stats, err := target.Stats()
	if err != nil {
		return result, err
	}
	if !merge && stats.Total > 0 {
		return result, v2.ErrVaultExists
	}
	batch := func() *StoreBatch { return &StoreBatch{s: s, ws: ws, ctx: ctx, grant: grant} }
	var space [32]byte
	if t.space.Dim != 0 {
		space = t.space.SpaceID()
		ptr, ok, err := target.ActiveSpacePtr()
		if err != nil {
			return result, err
		}
		if ok && ptr.HasServing {
			if ptr.ServingSpaceID != space {
				return result, errors.New("incompatible embedding spaces")
			}
		} else {
			reg, err := v2.PrepareRegisterSpace(t.space)
			if err != nil {
				return result, err
			}
			active, err := v2.PrepareSetActiveSpacePtr(codec.ActiveSpacePtr{HasServing: true, ServingSpaceID: space, Epoch: ptr.Epoch + 1}, ptr.Epoch)
			if err != nil {
				return result, err
			}
			b := batch()
			b.commands = []v2.Prepared{reg, active}
			if _, err = b.submit(); err != nil {
				return result, err
			}
		}
	}
	var resume []id
	pending := make(map[id]string)
	planned := make(map[id]bool)
	position := make(map[id]int, len(t.ids))
	parents := make(map[id][]id)
	superseded := make(map[id]bool)
	transferID := t.identity(reset)
	var first id
	start := stats.NextOrdinal
	existing := make(map[id]uint64)
	for _, key := range t.ids {
		if err := ctx.Err(); err != nil {
			return result, err
		}
		if h, found, err := target.Memories().GetHeader(key); err != nil {
			return result, err
		} else if found {
			progress, err := target.Memories().PendingImport(key)
			if err != nil {
				return result, err
			}
			if progress.Transfer == transferID {
				first, start = key, h.DenseOrdinal
			}
			if progress.Links != "" {
				pending[key] = progress.Links
				resume = append(resume, key)
			}
			existing[key] = h.DenseOrdinal
			position[key] = 0
			continue
		}
		planned[key] = true
		rows, err := t.edges(key)
		if err != nil {
			return result, err
		}
		for _, a := range rows {
			if a.Edge.RelType == codec.RelSupersedes {
				parents[key] = append(parents[key], a.TargetID)
				superseded[a.TargetID] = true
			}
		}
	}
	if len(pending) > 0 && stats.NextOrdinal > stats.Total {
		for key := range planned {
			deleted, err := target.Memories().IsHardDeleted(key)
			if err != nil {
				return result, err
			}
			if deleted {
				return result, v2.ErrConflict
			}
		}
	}
	dest := mergeDestination{superseded: superseded, copied: make(map[id]uint64)}
	for key, ordinal := range existing {
		if ordinal >= start {
			dest.copied[key] = ordinal
		}
	}
	now := s.now()
	owners, err := contentOwners(ctx, target, now.UnixNano(), nil, &dest)
	if err != nil {
		return result, err
	}
	priority := make(map[id]bool)
	for hash, owner := range t.owners {
		_, copied := dest.copied[owner]
		if !planned[owner] && !copied || superseded[owner] {
			continue
		}
		if _, ok := owners.byKey[hash]; ok {
			continue
		}
		owners.byKey[hash] = owner
		if planned[owner] {
			priority[owner] = true
		}
	}
	order, err := transferOrder(t.ids, planned, parents, priority)
	if err != nil {
		return result, err
	}
	order = append(resume, order...)
	for i, key := range order {
		position[key] = i + 1
	}
	endpoint := func(key id) (int, error) {
		if i, ok := position[key]; ok {
			return i, nil
		}
		h, found, err := target.Memories().GetHeader(key)
		if !found {
			return -1, err
		}
		existing[key] = h.DenseOrdinal
		return 0, err
	}
	ordinals := make(map[id][]codec.Ordinal)
	for _, key := range t.ids {
		if err := ctx.Err(); err != nil {
			return result, err
		}
		rows, err := t.ordinals(key)
		if err != nil {
			return result, err
		}
		for _, o := range rows {
			if position[key] > 0 {
				ordinals[key] = append(ordinals[key], o)
			}
			if position[o.ChildID] > 0 && o.ChildID != key {
				ordinals[o.ChildID] = append(ordinals[o.ChildID], o)
			}
		}
	}
	for _, key := range order {
		if err := ctx.Err(); err != nil {
			return result, err
		}
		r, err := t.read(key)
		if err != nil {
			return result, err
		}
		var links transferLinks
		marker := pending[key]
		group := func(peer id) *linkGroup {
			if marker == "" || existing[peer] <= existing[key] {
				return &links.linkGroup
			}
			return links.forArrival(existing[peer])
		}
		for _, o := range ordinals[key] {
			peer := id(o.ChildID)
			if peer == key {
				peer = o.ParentID
			}
			dst, err := endpoint(peer)
			if err != nil {
				return result, err
			}
			if dst >= 0 && dst <= position[key] {
				g := group(peer)
				g.ordinals = append(g.ordinals, o)
			}
		}
		var lineage []v2.Prepared
		for _, a := range r.edges {
			dst, err := endpoint(a.TargetID)
			if err != nil {
				return result, err
			}
			if dst < 0 || dst > position[key] {
				continue
			}
			if a.Edge.RelType != codec.RelSupersedes {
				g := group(a.TargetID)
				g.edges = append(g.edges, a)
			} else if planned[key] {
				p, err := v2.PrepareImportAssociation(a, s.clock)
				if err != nil {
					return result, err
				}
				lineage = append(lineage, p)
			}
		}
		for _, a := range r.incoming {
			src, ok := position[a.SourceID]
			if ok && src < position[key] && a.Edge.RelType != codec.RelSupersedes {
				g := group(a.SourceID)
				g.edges = append(g.edges, a)
			}
		}
		if marker != "" {
			if len(planned) > 0 {
				links.finishCheck = v2.PrepareCheckImportOrdinal(stats.NextOrdinal)
			}
			if err := links.finish(batch, transferID, r, ordinals[key], marker); err != nil {
				return result, err
			}
			continue
		}
		e := r.memory
		if reset {
			if e.ValidFrom.IsZero() && !e.CreatedAt.Equal(now) {
				e.ValidFrom = e.CreatedAt
				r.implicitStart = !e.ValidFrom.IsZero()
			}
			e.CreatedAt = now
			e.UpdatedAt = now
			e.LastAccess = now
			e.AccessCount = 0
		}
		if !merge {
			e.AccessCount = 0
		}
		in, err := s.rememberInput(e, space)
		if err != nil {
			return result, err
		}
		in.Entities = r.entities
		in.Relationships = r.relationships
		event := v2.CopyEvent
		if r.implicitStart {
			event = v2.CopyImplicitStartEvent
		}
		meta := recordMetadata(e, codec.ProvenanceRecord{Event: event, Actor: e.CreatedBy})
		meta.Stages = r.stages
		meta.Superseded = superseded[key]
		var progress v2.ImportProgress
		if merge && first == (id{}) && position[key] < len(order) {
			first = key
			progress.Transfer = transferID
			meta.Provenance.Detail = progress.Detail()
		}
		var native [32]byte
		if in.DedupByContent {
			window := contentKey(e, r.implicitStart)
			meta.ContentOwner = owners.byKey[window]
			native = v2.NativeContentKey(e.Concept, window)
			nativeOwner := owners.byKey[native]
			_, recorded := t.owners[window]
			meta.SkipNativeOwner = (recorded || nativeOwner != (id{})) && nativeOwner != key
		}
		p, err := v2.PrepareRecord(in, meta, s.clock)
		if err != nil {
			return result, err
		}
		b := batch()
		b.commands = []v2.Prepared{p}
		if u := r.upsert; u != nil {
			p, err := v2.PrepareImportUpsertKey(u.hash, key, u.current)
			if err := b.add(ctx, ws, p, err); err != nil {
				return result, err
			}
		}
		b.commands = append(b.commands, lineage...)
		if err := t.reclaimContent(b, owners, parents[key]); err != nil {
			return result, err
		}
		if owner, ok := owners.unindexed[native]; ok {
			claim, err := v2.PrepareImportContentOwner(native, owner)
			if err := b.add(ctx, ws, claim, err); err != nil {
				return result, err
			}
			delete(owners.unindexed, native)
		}
		core := len(b.commands)
		if err := links.prepare(b); err != nil {
			return result, err
		}
		hasLinks := len(b.commands) > core
		last := position[key] == len(order)
		if first != (id{}) && last {
			finish, err := v2.PrepareFinishTransfer(first, transferID)
			if err := b.add(ctx, ws, finish, err); err != nil {
				return result, err
			}
		}
		err = b.Commit()
		if errors.Is(err, v2.ErrTooLarge) && hasLinks {
			progress.Links, err = links.sortAndMark(transferID, r, ordinals[key])
			if err != nil {
				return result, err
			}
			meta.Provenance.Detail = progress.Detail()
			p, err = v2.PrepareRecord(in, meta, s.clock)
			if err != nil {
				return result, err
			}
			check := v2.PrepareCheckImportOrdinal(stats.NextOrdinal + uint64(result.EngramCount))
			coreBatch := batch()
			coreBatch.commands = append([]v2.Prepared{check, p}, b.commands[1:core]...)
			err = coreBatch.Commit()
		} else if last {
			first = id{}
		}
		if err != nil {
			return result, err
		}
		result.EngramCount++
		if progress.Links != "" {
			if !last {
				links.finishCheck = v2.PrepareCheckImportOrdinal(stats.NextOrdinal + uint64(result.EngramCount))
			}
			if err := links.commit(batch, key, progress.Links, 0); err != nil {
				return result, err
			}
		}
		result.TotalKeys += int64(len(b.commands))
		if onCopy != nil {
			onCopy(result.EngramCount)
		}
	}
	if first != (id{}) {
		finish, err := v2.PrepareFinishTransfer(first, transferID)
		if err != nil {
			return result, err
		}
		if _, err := s.commit(ctx, grant, finish); err != nil {
			return result, err
		}
	}
	if t.episodes != nil {
		if err := copyEpisodes(t.episodes, target, batch); err != nil {
			return result, err
		}
	}
	return result, nil
}

func (t *transfer) reclaimContent(b *StoreBatch, owners contentSelection, predecessors []id) error {
	for _, pred := range predecessors {
		released, ok := owners.released[pred]
		if !ok {
			continue
		}
		for _, key := range released {
			owner := cmp.Or(owners.byKey[key], t.owners[key])
			if owner == (id{}) {
				continue
			}
			claim, err := v2.PrepareImportContentOwner(key, owner)
			if err := b.add(b.ctx, b.ws, claim, err); err != nil {
				return err
			}
		}
	}
	return nil
}

type linkGroup struct {
	edges    []v2.AssocRecord
	ordinals []codec.Ordinal
}

type transferLinks struct {
	linkGroup
	later       map[uint64]*linkGroup
	finishCheck v2.Prepared
}

func (l *transferLinks) forArrival(ordinal uint64) *linkGroup {
	if l.later == nil {
		l.later = make(map[uint64]*linkGroup)
	}
	if l.later[ordinal] == nil {
		l.later[ordinal] = &linkGroup{}
	}
	return l.later[ordinal]
}

func (l linkGroup) sortAndMark(transferID string, r *transferRecord, incident []codec.Ordinal) (string, error) {
	slices.SortFunc(l.edges, func(a, b v2.AssocRecord) int {
		return cmp.Or(storage.CompareULIDs(a.SourceID, b.SourceID), storage.CompareULIDs(a.TargetID, b.TargetID), cmp.Compare(a.Edge.RelType, b.Edge.RelType))
	})
	slices.SortFunc(l.ordinals, func(a, b codec.Ordinal) int {
		return cmp.Or(storage.CompareULIDs(a.ParentID, b.ParentID), storage.CompareULIDs(a.ChildID, b.ChildID))
	})
	h := sha256.New()
	if err := msgpack.NewEncoder(h).Encode([]any{transferID, r.memory.Concept, r.memory.Content, r.edges, r.incoming, incident, l.edges, l.ordinals}); err != nil {
		return "", err
	}
	return fmt.Sprintf("%s%x", v2.PendingLinkPrefix, h.Sum(nil)), nil
}

func (l linkGroup) prepare(b *StoreBatch) error {
	for _, a := range l.edges {
		p, err := v2.PrepareImportAssociation(a, b.s.clock)
		if err := b.add(b.ctx, b.ws, p, err); err != nil {
			return err
		}
	}
	for _, o := range l.ordinals {
		p, err := v2.PrepareImportOrdinal(o)
		if err := b.add(b.ctx, b.ws, p, err); err != nil {
			return err
		}
	}
	return nil
}

func (l transferLinks) finish(batch func() *StoreBatch, transferID string, r *transferRecord, incident []codec.Ordinal, pending string) error {
	marker, err := l.sortAndMark(transferID, r, incident)
	if err != nil {
		return err
	}
	original, cursor, ok := strings.Cut(pending, "/")
	if marker != original {
		return fmt.Errorf("unfinished copy of %s requires the original links: %w", r.memory.ID, v2.ErrConflict)
	}
	var completed int
	if ok {
		completed, err = strconv.Atoi(cursor)
		if err != nil || completed <= 0 {
			return v2.ErrConflict
		}
	}
	return l.commit(batch, r.memory.ID, marker, completed)
}

func (l transferLinks) commit(batch func() *StoreBatch, key id, marker string, completed int) error {
	remaining := batch()
	skip := completed
	prepare := func(group linkGroup) error {
		edges := min(skip, len(group.edges))
		group.edges = group.edges[edges:]
		skip -= edges
		ordinals := min(skip, len(group.ordinals))
		group.ordinals = group.ordinals[ordinals:]
		skip -= ordinals
		return group.prepare(remaining)
	}
	if err := prepare(l.linkGroup); err != nil {
		return err
	}
	for _, ordinal := range slices.Sorted(maps.Keys(l.later)) {
		if err := prepare(*l.later[ordinal]); err != nil {
			return err
		}
	}
	commands := remaining.commands
	if len(commands) == 0 {
		return v2.ErrConflict
	}
	size := len(commands)
	for len(commands) > 0 {
		size = min(size, len(commands))
		final := size == len(commands)
		progress, err := v2.PrepareAdvanceImportLinks(key, marker, completed, completed+size, final)
		if err != nil {
			return err
		}
		b := batch()
		b.commands = append([]v2.Prepared{progress}, commands[:size]...)
		if final && l.finishCheck != nil {
			b.commands = append(b.commands, l.finishCheck)
		}
		err = b.Commit()
		if errors.Is(err, v2.ErrTooLarge) && size > 1 {
			size /= 2
			continue
		}
		if err != nil {
			return err
		}
		completed += size
		commands = commands[size:]
	}
	return nil
}

func copyEpisodes(source, target v2.View, batch func() *StoreBatch) error {
	episodes, err := source.ListEpisodes(0)
	if err != nil {
		return err
	}
	for _, ep := range episodes {
		if _, exists, err := target.GetEpisode(ep.ID); err != nil {
			return err
		} else if exists {
			continue
		}
		frames, err := source.ListEpisodeFrames(ep.ID)
		if err != nil {
			return err
		}
		b := batch()
		open := ep
		open.ClosedAt = nil
		create, err := v2.PreparePutEpisode(open)
		if err != nil {
			return err
		}
		b.commands = append(b.commands, create)
		for _, frame := range frames {
			row, err := v2.PreparePutEpisodeFrame(frame)
			if err != nil {
				return err
			}
			b.commands = append(b.commands, row)
		}
		if ep.ClosedAt != nil {
			closeEpisode, err := v2.PreparePutEpisode(ep)
			if err != nil {
				return err
			}
			b.commands = append(b.commands, closeEpisode)
		}
		if err := b.Commit(); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) ExportVaultData(ctx context.Context, ws [8]byte, name string, opts storage.ExportOpts, w io.Writer) (*storage.ExportResult, error) {
	v, err := s.Pin(ctx, ws)
	if err != nil {
		return nil, err
	}
	defer v.Close()
	now := s.now()
	t, err := pinnedTransfer(ctx, v, now.UnixNano())
	if err != nil {
		return nil, err
	}
	var manifest []byte
	if spec := t.space; spec.Dim != 0 {
		full := spaces.SpaceSpec{Provider: spec.Provider, EndpointID: spec.EndpointID, Model: spec.Model, Revision: spec.ModelRev, Dim: int(spec.Dim), Pooling: spec.Pooling, QueryPrefix: spec.QueryPrefix, PassagePrefix: spec.PassagePrefix, Truncation: spec.Truncation, Normalization: spec.Normalization, Quantization: spec.Quantization}
		space, err := storage.ArchiveSpaceID(full)
		if err != nil {
			return nil, err
		}
		opts.EmbedderModel = spec.Model
		opts.Dimension = full.Dim
		manifest, err = msgpack.Marshal(storage.ActiveManifest(spaces.Space{ID: space, Dim: full.Dim}, full, space))
		if err != nil {
			return nil, err
		}
	}
	hashes := slices.SortedFunc(maps.Keys(t.owners), func(a, b [32]byte) int { return bytes.Compare(a[:], b[:]) })
	scan := func(visit func([]byte, []byte) error) error {
		var callers []id
		for _, key := range t.ids {
			if err := ctx.Err(); err != nil {
				return err
			}
			r, _, err := transferEngram(v, key)
			if err != nil {
				return err
			}
			raw, err := storage.EncodeArchiveEngram(r.memory, r.implicitStart)
			if err != nil {
				return err
			}
			if err = visit(keys.EngramKey(ws, key), raw); err != nil {
				return err
			}
		}
		for _, reverse := range []bool{false, true} {
			for _, key := range t.ids {
				rows, err := v.Relations().GetForward(key, 0)
				if err != nil {
					return err
				}
				for _, a := range edges(rows, false) {
					k := keys.AssocFwdKey(ws, key, a.Weight, a.TargetID)
					if reverse {
						k = keys.AssocRevKey(ws, a.TargetID, a.Weight, key)
					}
					raw := storage.EncodeArchiveAssociation(a)
					if err = visit(k, raw[:]); err != nil {
						return err
					}
				}
			}
		}
		for _, key := range t.ids {
			if err := ctx.Err(); err != nil {
				return err
			}
			ord, err := v.ListOrdinals(key)
			if err != nil {
				return err
			}
			for _, o := range ord {
				if err = visit(keys.OrdinalKey(ws, key, o.ChildID), binary.BigEndian.AppendUint32(nil, uint32(o.Ordinal))); err != nil {
					return err
				}
			}
		}
		for _, hash := range hashes {
			if err := ctx.Err(); err != nil {
				return err
			}
			owner := t.owners[hash]
			if err := visit(keys.ContentHashKey(ws, hash), owner[:]); err != nil {
				return err
			}
		}
		for _, key := range t.ids {
			h, ok, err := v.Memories().GetHeader(key)
			if err != nil {
				return err
			}
			if !ok {
				return v2.ErrNotFound
			}
			u, err := transferUpsert(v, h)
			if err != nil {
				return err
			}
			if u == nil {
				continue
			}
			k, value := keys.UpsertKeyKey(ws, u.hash), key[:]
			if !u.current {
				k, value = append(k, key[:]...), []byte{formerUpsertMarker}
			}
			if err = visit(k, value); err != nil {
				return err
			}
		}
		if manifest != nil {
			for _, key := range t.ids {
				if err := ctx.Err(); err != nil {
					return err
				}
				vec, ok, err := v.Vectors().GetVector(t.space.SpaceID(), key)
				if err != nil {
					return err
				}
				if !ok || vec.Origin == codec.VectorOriginLegacyUnattributed {
					continue
				}
				h, found, err := v.Memories().GetHeader(key)
				if err != nil {
					return err
				}
				if !found || h.InputRev != vec.InputRev {
					continue
				}
				if err = visit(keys.EmbeddingKey(ws, key), erf.EncodeQuantizedEmbedding(vec.ToFloat32())); err != nil {
					return err
				}
				if vec.Origin == codec.VectorOriginCaller {
					callers = append(callers, key)
				}
			}
			if err := visit(keys.SpaceManifestKey(ws), manifest); err != nil {
				return err
			}
			for _, key := range callers {
				if err := visit(keys.CallerEmbeddingKey(ws, key), []byte{1}); err != nil {
					return err
				}
			}
		}
		return ctx.Err()
	}
	return storage.WriteVaultArchive(name, opts, now, w, scan)
}

func (s *Store) ImportVaultData(ctx context.Context, ws [8]byte, name string, opts storage.ImportOpts, r io.Reader) (*storage.ExportResult, error) {
	if keys.VaultPrefix(name) != ws {
		return nil, storage.ErrVaultNameCollision
	}
	var t transfer
	records := make(map[id]*transferRecord)
	hints := make(map[[32]byte]id)
	claimed := make(map[[32]byte]bool)
	get := func(key id) *transferRecord {
		if records[key] == nil {
			records[key] = &transferRecord{}
		}
		return records[key]
	}
	vectors := false
	m, space, err := storage.ReadVaultArchive(ctx, ws, opts, r, func(k, raw []byte) error {
		switch k[0] {
		case prefix.Engram:
			key := id(k[9:])
			e, implicit, err := storage.DecodeArchiveEngram(key, raw)
			if err != nil {
				return err
			}
			e.Associations = nil
			rec := get(key)
			rec.memory = e
			rec.implicitStart = implicit
			t.ids = append(t.ids, key)
		case prefix.Embedding:
			e := get(id(k[9:])).memory
			if e == nil {
				return v2.ErrDanglingEndpoint
			}
			e.Embedding = erf.DecodeQuantizedEmbedding(raw)
			if len(e.Embedding) == 0 {
				return codec.ErrInvalidVector
			}
			vectors = true
		case prefix.EmbedModel:
			if k[9] == 'a' {
				e := get(id(k[10:])).memory
				if e == nil {
					return v2.ErrDanglingEndpoint
				}
				e.CallerVector = true
			}
		case prefix.AssocFwd:
			if len(k) != 45 || len(raw) < 18 {
				return v2.ErrInvalidRequest
			}
			a := storage.DecodeArchiveAssociation(raw)
			a.TargetID = id(k[29:])
			a.Weight = keys.WeightFromComplement([4]byte(k[25:29]))
			edge := v2.AssocRecord{SourceID: id(k[9:25]), TargetID: a.TargetID, Edge: archiveEdge(a)}
			src, dst := get(edge.SourceID), get(edge.TargetID)
			src.edges = append(src.edges, edge)
			dst.incoming = append(dst.incoming, edge)
		case prefix.Ordinal:
			if len(k) != 41 || len(raw) != 4 {
				return v2.ErrInvalidRequest
			}
			rec := get(id(k[9:25]))
			rec.ordinals = append(rec.ordinals, codec.Ordinal{ParentID: id(k[9:25]), ChildID: id(k[25:]), Ordinal: int32(binary.BigEndian.Uint32(raw))})
		case prefix.ContentHash:
			if len(k) != 41 || len(raw) != 16 {
				return v2.ErrInvalidRequest
			}
			hash := [32]byte(k[9:])
			if _, ok := hints[hash]; ok {
				return v2.ErrInvalidRequest
			}
			hints[hash] = id(raw)
		case prefix.UpsertKey:
			var owner id
			u := &transferredUpsert{}
			switch {
			case len(k) == 41 && len(raw) == 16:
				owner = id(raw)
				u.hash = [32]byte(k[9:])
				if claimed[u.hash] {
					return v2.ErrInvalidRequest
				}
				claimed[u.hash] = true
				u.current = true
			case len(k) == 57 && len(raw) == 1 && raw[0] == formerUpsertMarker:
				owner = id(k[41:])
				u.hash = [32]byte(k[9:41])
			default:
				return v2.ErrInvalidRequest
			}
			rec := records[owner]
			if owner == (id{}) || rec == nil || rec.memory == nil || rec.upsert != nil || rec.memory.DedupMode == storage.DedupByContent {
				return v2.ErrInvalidRequest
			}
			rec.upsert = u
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if space != nil {
		spec := space.Specs[space.State.Active.ID]
		t.space = storage.ArchiveSpaceSpec(spec)
	} else if vectors {
		return nil, errors.New("missing embedding space manifest")
	}
	t.owners, err = archiveContentOwners(ctx, records, hints, s.now())
	if err != nil {
		return nil, err
	}
	t.read = func(key id) (*transferRecord, error) { return records[key], nil }
	t.edges = func(key id) ([]v2.AssocRecord, error) { return records[key].edges, nil }
	t.ordinals = func(key [16]byte) ([]codec.Ordinal, error) { return records[key].ordinals, nil }
	t.source = fmt.Sprintf("archive %x", keys.VaultPrefix(m.Vault))
	s.VaultPrefix(name)
	return s.receive(ctx, ws, t, true, opts.ResetMetadata || m.ResetMetadata, nil)
}

func archiveContentOwners(ctx context.Context, records map[id]*transferRecord, hints map[[32]byte]id, now time.Time) (map[[32]byte]id, error) {
	if len(hints) == 0 {
		return nil, nil
	}
	owners := make(map[[32]byte]id)
	for owner, rec := range records {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		e := rec.memory
		if owner == (id{}) || e == nil || rec.upsert != nil || e.DedupMode == storage.DedupIndependent {
			continue
		}
		legacyOwner := hints[storage.ContentHash(e.Content)] == owner
		if legacyOwner && e.DedupMode == storage.DedupUnspecified {
			e.DedupMode = storage.DedupByContent
		}
		if e.DedupMode != storage.DedupByContent {
			continue
		}
		if codec.LifecycleState(e.State).IsRetired() || e.IsExpired(now) {
			continue
		}
		if slices.ContainsFunc(rec.incoming, func(a v2.AssocRecord) bool { return a.Edge.RelType == codec.RelSupersedes }) {
			continue
		}
		window := contentKey(e, rec.implicitStart)
		native := v2.NativeContentKey(e.Concept, window)
		for _, key := range [2][32]byte{window, native} {
			if hints[key] == owner || legacyOwner && owners[key] == (id{}) {
				owners[key] = owner
			}
		}
	}
	return owners, nil
}

func transferOrder(keys []id, planned map[id]bool, parents map[id][]id, priority map[id]bool) ([]id, error) {
	order := make([]id, 0, len(planned))
	pending := make(map[id]int)
	children := make(map[id][]id)
	for _, key := range keys {
		if !planned[key] {
			continue
		}
		for _, parent := range parents[key] {
			if planned[parent] {
				pending[key]++
				children[parent] = append(children[parent], key)
			}
		}
	}
	var deferred []id
	ready := func(key id) {
		if len(priority) > 0 && !priority[key] && len(children[key]) == 0 {
			deferred = append(deferred, key)
		} else {
			order = append(order, key)
		}
	}
	for _, key := range keys {
		if planned[key] && pending[key] == 0 {
			ready(key)
		}
	}
	for i := 0; i < len(order); i++ {
		for _, child := range children[order[i]] {
			pending[child]--
			if pending[child] == 0 {
				ready(child)
			}
		}
	}
	order = append(order, deferred...)
	if len(order) != len(planned) {
		return nil, v2.ErrInvalidRequest
	}
	return order, nil
}

func archiveEdge(a storage.Association) codec.AssocEdge {
	e := codec.AssocEdge{RelType: codec.RelType(a.RelType), Weight: min(a.Weight, 1), Confidence: a.Confidence, PeakWeight: min(a.PeakWeight, 1), CoActivationCount: a.CoActivationCount}
	if !a.CreatedAt.IsZero() {
		e.TimePresenceMask |= codec.AssocTimeCreated
		e.CreatedAtNs = a.CreatedAt.UnixNano()
	}
	if a.LastActivated != 0 {
		e.TimePresenceMask |= codec.AssocTimeLastActivated
		e.LastActivatedAtNs = int64(a.LastActivated) * int64(time.Second)
	}
	if a.RestoredAt != 0 {
		e.TimePresenceMask |= codec.AssocTimeRestored
		e.RestoredAtNs = int64(a.RestoredAt) * int64(time.Second)
	}
	return e
}
