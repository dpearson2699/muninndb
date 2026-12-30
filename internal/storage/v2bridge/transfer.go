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
	"math"
	"slices"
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
	upsert        *transferredUpsert
	publicOwner   id
	nativeOwner   id
	edges         []v2.AssocRecord
	superseded    bool
	ordinals      []codec.Ordinal
	transferEnrichment
}

type transferEnrichment struct {
	stages        []codec.DigestState
	entities      []v2.InlineEntityInput
	relationships []v2.InlineRelationshipInput
}

type transferredUpsert struct {
	Hash    [32]byte
	Current bool
}

const formerUpsertMarker = 'f'

func transferUpsert(v v2.View, h *codec.HeaderV2) (*transferredUpsert, error) {
	if !h.HasOwnerHash || (h.Ownership != codec.OwnershipUpsert && h.Ownership != codec.OwnershipFormer) {
		return nil, nil
	}
	u := &transferredUpsert{Hash: h.OwnerHash}
	if h.Ownership == codec.OwnershipUpsert {
		owner, err := v.LookupUpsertKey(h.OwnerHash)
		if err != nil {
			return nil, err
		}
		u.Current = owner == h.ID
	}
	return u, nil
}

type transfer struct {
	source   string
	episodes v2.View
	space    codec.SpaceSpec
	ids      []id
	owners   map[[32]byte]id
	hints    map[[32]byte]id
	read     func(key id, planning bool) (*transferRecord, error)
	edges    func(id) ([]v2.AssocRecord, error)
	ordinals func([16]byte) ([]codec.Ordinal, error)
}

func transferEngram(v v2.View, key id, space [32]byte) (*transferRecord, *codec.HeaderV2, error) {
	h, body, ok, err := v.Memories().Get(key)
	if err != nil {
		return nil, nil, err
	}
	if !ok {
		return nil, nil, v2.ErrNotFound
	}
	e := record(h, body)
	if space != ([32]byte{}) {
		vec, ok, err := v.Vectors().GetVector(space, key)
		if err != nil {
			return nil, nil, err
		}
		if ok && vec.InputRev == h.InputRev && vec.Origin != codec.VectorOriginLegacyUnattributed {
			e.Embedding = vec.ToFloat32()
			e.CallerVector = vec.Origin == codec.VectorOriginCaller
			e.EmbedDim = storage.EmbedDimension(storage.DimFromLen(len(e.Embedding)))
		}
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
	var serving [32]byte
	if ok && ptr.HasServing {
		serving = ptr.ServingSpaceID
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
	t.read = func(key id, planning bool) (*transferRecord, error) {
		r, h, err := transferEngram(v, key, serving)
		if err != nil {
			return nil, err
		}
		r.upsert, err = transferUpsert(v, h)
		if err != nil || !planning {
			return r, err
		}
		if h.Ownership == codec.OwnershipContent {
			window := contentKey(r.memory, r.implicitStart)
			r.publicOwner, err = v.Memories().PublicContentOwner(window, math.MinInt64)
			if err != nil {
				return nil, err
			}
			explicit := !r.implicitStart && !r.memory.ValidFrom.IsZero()
			r.nativeOwner, err = v.Memories().ContentWindowOwner(h, h.ValidFromNs, explicit, math.MinInt64)
			if err != nil {
				return nil, err
			}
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
	delivery := transferDelivery{batch: batch, stats: stats, result: result}
	delivery.progress.Source = fmt.Sprintf("%x", sha256.Sum256([]byte(t.source)))
	planned := make(map[id]bool)
	arrivals := make(map[id]uint64, len(t.ids))
	start := stats.NextOrdinal
	foreign := make(map[id]bool)
	checkPending := func(key id) error {
		progress, err := target.Memories().PendingImport(key)
		if err != nil || progress.Source == "" {
			return err
		}
		if progress.Source != delivery.progress.Source {
			foreign[key] = true
			return nil
		}
		ordinal, offered := arrivals[key]
		if !offered {
			return fmt.Errorf("unfinished copy of %s requires the original source: %w", key, v2.ErrConflict)
		}
		delivery.first, start = key, ordinal
		delivery.progress = progress
		return nil
	}
	for _, key := range t.ids {
		if err := ctx.Err(); err != nil {
			return result, err
		}
		h, found, err := target.Memories().GetHeader(key)
		if err != nil {
			return result, err
		}
		if !found {
			if stats.NextOrdinal > stats.Total {
				deleted, err := target.Memories().IsHardDeleted(key)
				if err != nil {
					return result, err
				}
				if deleted {
					return result, v2.ErrConflict
				}
			}
			planned[key] = true
			continue
		}
		arrivals[key] = h.DenseOrdinal
		if err := checkPending(key); err != nil {
			return result, err
		}
	}
	parents := make(map[id][]id)
	superseded := make(map[id]bool)
	lineage := make(map[id][]v2.AssocRecord)
	for key := range planned {
		if err := ctx.Err(); err != nil {
			return result, err
		}
		rows, err := t.edges(key)
		if err != nil {
			return result, err
		}
		for _, a := range rows {
			if a.Edge.RelType == codec.RelSupersedes {
				parents[key] = append(parents[key], a.TargetID)
				superseded[a.TargetID] = true
				lineage[key] = append(lineage[key], a)
			}
		}
	}
	dest := mergeDestination{superseded: superseded, copied: make(map[id]uint64)}
	dest.checkPending = func(key id) error {
		if _, checked := arrivals[key]; checked {
			return nil
		}
		return checkPending(key)
	}
	for key, ordinal := range arrivals {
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
	for i, key := range order {
		arrivals[key] = stats.NextOrdinal + uint64(i)
	}
	if delivery.first != (id{}) {
		foreign = nil
	} else if len(order) > 0 {
		delivery.first = order[0]
	}
	var links transferLinks
	if delivery.first != (id{}) || len(foreign) != 0 {
		links, err = t.planLinks(ctx, target, arrivals, foreign, reset, &delivery)
		if err != nil {
			return result, err
		}
	}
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
	if delivery.first != (id{}) && (len(links.outstanding) > 0 || len(order) == 0) {
		if err := delivery.deliver(nil, links.outstanding, len(order) == 0); err != nil {
			return result, err
		}
	}
	for i, key := range order {
		if err := ctx.Err(); err != nil {
			return result, err
		}
		r, err := t.read(key, false)
		if err != nil {
			return result, err
		}
		r.transferEnrichment = delivery.enrichment[key]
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
			p, err := v2.PrepareImportUpsertKey(u.Hash, key, u.Current)
			if err := b.add(ctx, ws, p, err); err != nil {
				return result, err
			}
		}
		for _, a := range lineage[key] {
			if _, found := arrivals[a.TargetID]; !found {
				delivery.hasLinks = true
				if _, found, err := target.Memories().GetHeader(a.TargetID); err != nil {
					return result, err
				} else if !found {
					continue
				}
			}
			p, err := v2.PrepareImportAssociation(a, s.clock)
			if err := b.add(ctx, ws, p, err); err != nil {
				return result, err
			}
		}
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
		if err := delivery.deliver(b.commands, links.groups[arrivals[key]], i == len(order)-1); err != nil {
			return result, err
		}
		if onCopy != nil {
			onCopy(result.EngramCount)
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

type transferLink struct {
	key     string
	edge    *v2.AssocRecord
	ordinal *codec.Ordinal
}

type transferLinks struct {
	outstanding []transferLink
	groups      map[uint64][]transferLink
}

func arrivalStart(ordinal uint64) string {
	return fmt.Sprintf("%016x", ordinal)
}

func (t *transfer) planLinks(ctx context.Context, target v2.View, arrivals map[id]uint64, foreign map[id]bool, reset bool, d *transferDelivery) (transferLinks, error) {
	links := transferLinks{groups: make(map[uint64][]transferLink)}
	d.enrichment = make(map[id]transferEnrichment)
	cursor := cmp.Or(d.progress.Links, arrivalStart(d.stats.NextOrdinal))
	enqueue := func(from, to id, link transferLink) error {
		if foreign[from] || foreign[to] {
			return v2.ErrConflict
		}
		peer, found := arrivals[to]
		if d.first == (id{}) || link.edge != nil && link.edge.Edge.RelType == codec.RelSupersedes {
			return nil
		}
		d.hasLinks = true
		if !found {
			h, found, err := target.Memories().GetHeader(to)
			if err != nil || !found {
				return err
			}
			peer = h.DenseOrdinal
			arrivals[to] = peer
		}
		arrival := max(arrivals[from], peer)
		if link.edge != nil {
			link.key = fmt.Sprintf("%016x0%x%x%04x", arrival, from[:], to[:], uint16(link.edge.Edge.RelType))
		} else {
			link.key = fmt.Sprintf("%016x1%x%x", arrival, from[:], to[:])
		}
		if link.key <= cursor {
			return nil
		}
		if arrival < d.stats.NextOrdinal {
			links.outstanding = append(links.outstanding, link)
		} else {
			links.groups[arrival] = append(links.groups[arrival], link)
		}
		return nil
	}

	hash := sha256.New()
	fmt.Fprintf(hash, "%s/%t/", t.source, reset)
	encoder := msgpack.NewEncoder(hash)
	if err := encoder.Encode(t.space); err != nil {
		return transferLinks{}, err
	}
	for _, key := range sortedContentHashes(t.hints) {
		if err := ctx.Err(); err != nil {
			return transferLinks{}, err
		}
		if err := encoder.Encode([]any{key, t.hints[key]}); err != nil {
			return transferLinks{}, err
		}
	}
	for _, key := range t.ids {
		if err := ctx.Err(); err != nil {
			return transferLinks{}, err
		}
		edges, err := t.edges(key)
		if err != nil {
			return transferLinks{}, err
		}
		ordinals, err := t.ordinals(key)
		if err != nil {
			return transferLinks{}, err
		}
		if d.first != (id{}) {
			r, err := t.read(key, true)
			if err != nil {
				return transferLinks{}, err
			}
			e := *r.memory
			e.LastAccess, e.UpdatedAt, e.AccessCount = time.Time{}, time.Time{}, 0
			if err := encoder.Encode([]any{
				e, e.DedupMode, e.CallerVector, r.implicitStart, r.upsert, r.publicOwner, r.nativeOwner,
				r.stages, r.entities, r.relationships, edges, ordinals,
			}); err != nil {
				return transferLinks{}, err
			}
			if arrivals[key] >= d.stats.NextOrdinal && len(r.stages)+len(r.entities)+len(r.relationships) > 0 {
				d.enrichment[key] = r.transferEnrichment
			}
		}
		for i, a := range edges {
			if err := enqueue(key, a.TargetID, transferLink{edge: &edges[i]}); err != nil {
				return transferLinks{}, err
			}
		}
		for i, o := range ordinals {
			if err := enqueue(key, o.ChildID, transferLink{ordinal: &ordinals[i]}); err != nil {
				return transferLinks{}, err
			}
		}
	}
	fingerprint := fmt.Sprintf("%x", hash.Sum(nil))
	if d.progress.Transfer != "" && d.progress.Transfer != fingerprint {
		return transferLinks{}, fmt.Errorf("unfinished copy of %s requires the original source: %w", d.first, v2.ErrConflict)
	}
	d.progress.Transfer = fingerprint
	return links, nil
}

type transferDelivery struct {
	enrichment map[id]transferEnrichment
	batch      func() *StoreBatch
	stats      codec.VaultStats
	result     *storage.ExportResult
	first      id
	progress   v2.ImportProgress
	hasLinks   bool
}

func (d *transferDelivery) commit(core, links []v2.Prepared, cursor string) error {
	next := d.progress
	next.Links = cursor
	stats := d.stats
	if len(core) > 0 {
		stats.NextOrdinal++
		stats.Total++
	}
	b := d.batch()
	b.commands = append(b.commands, core...)
	b.commands = append(b.commands, links...)
	b.commands = append(b.commands, v2.PrepareAdvanceImport(d.first, d.progress, next, stats, d.hasLinks))
	if err := b.Commit(); err != nil {
		return err
	}
	d.progress = next
	d.stats = stats
	if len(core) > 0 {
		d.result.EngramCount++
	}
	d.result.TotalKeys += int64(len(core) + len(links))
	return nil
}

func (d *transferDelivery) deliver(core []v2.Prepared, links []transferLink, last bool) error {
	slices.SortFunc(links, func(a, b transferLink) int { return cmp.Compare(a.key, b.key) })
	b := d.batch()
	for _, link := range links {
		var p v2.Prepared
		var err error
		if link.edge != nil {
			p, err = v2.PrepareImportAssociation(*link.edge, b.s.clock)
		} else {
			p, err = v2.PrepareImportOrdinal(*link.ordinal)
		}
		if err := b.add(b.ctx, b.ws, p, err); err != nil {
			return err
		}
	}
	through := d.stats.NextOrdinal
	if len(core) > 0 {
		through++
	}
	next := arrivalStart(through)
	if last {
		next = ""
	}
	err := d.commit(core, b.commands, next)
	if !errors.Is(err, v2.ErrTooLarge) || len(links) == 0 {
		return err
	}
	if len(core) > 0 {
		if err := d.commit(core, nil, arrivalStart(d.stats.NextOrdinal)); err != nil {
			return err
		}
	}
	size := len(links)
	for i := 0; i < len(links); {
		end := min(i+size, len(links))
		cursor := next
		if end < len(links) {
			cursor = links[end-1].key
		}
		err := d.commit(nil, b.commands[i:end], cursor)
		if errors.Is(err, v2.ErrTooLarge) && size > 1 {
			size /= 2
			continue
		}
		if err != nil {
			return err
		}
		i = end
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

func sortedContentHashes(owners map[[32]byte]id) [][32]byte {
	return slices.SortedFunc(maps.Keys(owners), func(a, b [32]byte) int { return bytes.Compare(a[:], b[:]) })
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
	var serving [32]byte
	if spec := t.space; spec.Dim != 0 {
		serving = spec.SpaceID()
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
	hashes := sortedContentHashes(t.owners)
	scan := func(visit func([]byte, []byte) error) error {
		var callers []id
		for _, key := range t.ids {
			if err := ctx.Err(); err != nil {
				return err
			}
			r, _, err := transferEngram(v, key, serving)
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
			k, value := keys.UpsertKeyKey(ws, u.Hash), key[:]
			if !u.Current {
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
				vec, ok, err := v.Vectors().GetVector(serving, key)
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
			if edge.Edge.RelType == codec.RelSupersedes {
				dst.superseded = true
			}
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
				u.Hash = [32]byte(k[9:])
				if claimed[u.Hash] {
					return v2.ErrInvalidRequest
				}
				claimed[u.Hash] = true
				u.Current = true
			case len(k) == 57 && len(raw) == 1 && raw[0] == formerUpsertMarker:
				owner = id(k[41:])
				u.Hash = [32]byte(k[9:41])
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
	t.hints = hints
	t.read = func(key id, _ bool) (*transferRecord, error) { return records[key], nil }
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
		if rec.superseded {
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
