package v2bridge

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"hash/maphash"
	"io"
	"slices"
	"sync"
	"time"

	"github.com/scrypster/muninndb/internal/provenance"
	"github.com/scrypster/muninndb/internal/scoring"
	"github.com/scrypster/muninndb/internal/storage"
	"github.com/scrypster/muninndb/internal/storage/keys"
	"github.com/scrypster/muninndb/internal/v2/codec"
	v2 "github.com/scrypster/muninndb/internal/v2/storage"
)

type snapshotKey struct{}
type readSnapshot struct {
	store *Store
	ws    [8]byte
	view  v2.View
}

func (r readSnapshot) Close() error {
	if r.view != nil {
		return r.view.Close()
	}
	return nil
}

func (s *Store) ReadSnapshot(ctx context.Context, ws [8]byte) (context.Context, io.Closer, error) {
	v, err := s.Pin(ctx, ws)
	if err != nil && !errors.Is(err, v2.ErrVaultNotFound) {
		return ctx, nil, err
	}
	snap := readSnapshot{s, ws, v}
	return context.WithValue(ctx, snapshotKey{}, snap), snap, nil
}

func (s *Store) LineageReadVersion(ctx context.Context) (uint64, bool) {
	r, ok := ctx.Value(snapshotKey{}).(readSnapshot)
	if !ok {
		v, err := s.catalog(ctx)
		if err != nil {
			return 0, false
		}
		defer v.Close()
		return v.Stamp().Seq, true
	}
	if r.store != s || r.view == nil {
		return 0, false
	}
	return r.view.Stamp().Seq, true
}

var contradictionSeed = maphash.MakeSeed()

func (s *Store) ContradictsWriteGen(ws [8]byte) uint64 {
	v, err := s.Pin(context.Background(), ws)
	if err != nil {
		return 0
	}
	defer v.Close()
	stamp := v.Stamp()
	var key [24]byte
	copy(key[:], stamp.IncarnationID[:])
	binary.BigEndian.PutUint64(key[16:], stamp.ContradictsRev)
	return maphash.Bytes(contradictionSeed, key[:])
}

func (s *Store) Metrics() *storage.Metrics {
	v, err := s.catalog(context.Background())
	if err != nil {
		return &storage.Metrics{}
	}
	defer v.Close()
	return v.Metrics()
}

func (s *Store) Checkpoint(path string) error {
	v, err := s.catalog(context.Background())
	if err != nil {
		return err
	}
	defer v.Close()
	return v.Checkpoint(path)
}

func (s *Store) InitializeVaults(knownNames func() ([]string, error)) error {
	_, err := s.ListVaultNames()
	return err
}

func (s *Store) CreateEmptyVault(name string) (bool, error) {
	err := s.CreateVault(context.Background(), name)
	if errors.Is(err, v2.ErrVaultExists) {
		return false, nil
	}
	return err == nil, err
}

func (s *Store) DeleteVaultNameOnly(ctx context.Context, name string, ws [8]byte) error {
	if s.VaultPrefix(name) != ws {
		return storage.ErrVaultNameCollision
	}
	cmd, err := v2.PrepareDeleteEmptyVault(name)
	if err != nil {
		return err
	}
	_, err = s.admin(ctx, ws, cmd, false)
	if errors.Is(err, v2.ErrConflict) {
		return nil
	}
	if err == nil {
		s.forgetName(ws)
	}
	return emptyVaultError(err)
}

func (s *Store) prepareRetirement(ctx context.Context, name string, retirement storage.VaultRetirement) (*v2.PreparedBatch, error) {
	if retirement.MergeTarget == "" {
		return v2.PrepareVaultRetirement(v2.VaultRetirement{Name: name, RenameTo: retirement.RenameTo, Remove: true})
	}
	if retirement.RenameTo != "" {
		return nil, v2.ErrInvalidRequest
	}
	v, err := s.catalog(ctx)
	if err != nil {
		return nil, err
	}
	defer v.Close()
	cmd, err := v.PrepareMergeRetirement(ctx, name, retirement.MergeTarget)
	return cmd, writeError(err)
}

func (s *Store) RetireVault(ctx context.Context, name string, retirement storage.VaultRetirement) ([][]byte, error) {
	next := retirement.RenameTo
	cmd, err := s.prepareRetirement(ctx, name, retirement)
	if err != nil {
		return nil, err
	}
	ws := s.VaultPrefix(name)
	r, err := s.admin(ctx, ws, cmd, next != "")
	if err != nil {
		return nil, err
	}
	s.forgetName(ws)
	if next != "" {
		s.VaultPrefix(next)
	}
	return r.result.([]any)[0].([][]byte), nil
}

func (s *Store) HistoryStore() storage.HistoryStore { return s }
func (s *Store) Get(ctx context.Context, ws [8]byte, key [16]byte) ([]provenance.ProvenanceEntry, error) {
	rows, err := s.ListProvenance(ctx, ws, key)
	if err != nil {
		return nil, err
	}
	out := make([]provenance.ProvenanceEntry, 0, len(rows))
	for _, r := range rows {
		entry := provenance.ProvenanceEntry{Timestamp: time.Unix(0, r.RecordedAtNs).UTC(), AgentID: r.Actor, Operation: r.Event}
		if provenance.IsOriginOperation(r.Event) || r.Event == "resolve-fork" {
			entry.Source = provenance.SourceHuman
		} else if r.Event == "update-meta" {
			entry.Source = provenance.SourceInferred
		}
		if r.Detail != "" && json.Unmarshal([]byte(r.Detail), &entry.Details) != nil {
			entry.Note = r.Detail
		}
		out = append(out, entry)
	}
	return out, nil
}

func (s *Store) Origin(ctx context.Context, ws [8]byte, key [16]byte) (provenance.ProvenanceEntry, bool, error) {
	rows, err := s.Get(ctx, ws, key)
	for _, r := range rows {
		if provenance.IsOriginOperation(r.Operation) {
			return r, true, nil
		}
	}
	return provenance.ProvenanceEntry{}, false, err
}

func (s *Store) FeedbackStore() storage.FeedbackStore { return s }
func (s *Store) RecordFeedback(ctx context.Context, ws [8]byte, signal scoring.FeedbackSignal) {
	if !s.throttle.Allow(ws, signal) {
		return
	}
	s.feedbackMu.Lock()
	defer s.feedbackMu.Unlock()
	row, ok, err := s.GetVaultWeights(ctx, ws)
	if err != nil {
		return
	}
	weights := scoring.VaultWeights{VaultPrefix: ws, Weights: scoring.DefaultWeights(), LearningRate: 0.1}
	if ok {
		weights.Weights, weights.LearningRate, weights.UpdateCount, weights.UpdatedAt = row.Weights, row.LearningRate, row.UpdateCount, row.UpdatedAt
	}
	weights.Update(signal)
	_ = s.PutVaultWeights(ctx, ws, codec.VaultWeights{Weights: weights.Weights, LearningRate: weights.LearningRate, UpdateCount: weights.UpdateCount, UpdatedAt: weights.UpdatedAt})
}

func (s *Store) LockEngram(key id) func() {
	mu := &s.locks[key[15]]
	mu.Lock()
	return mu.Unlock
}

func (s *Store) LockDuplicateCluster(c storage.DuplicateCluster) func() {
	keys := make([]id, 1, len(c.Duplicates)+1)
	keys[0] = c.Survivor.ID
	for _, member := range c.Duplicates {
		keys = append(keys, member.ID)
	}
	return s.lockEngrams(keys)
}
func (s *Store) lockEngrams(ids []id) func() {
	var stripes [256]bool
	for _, k := range ids {
		stripes[k[15]] = true
	}
	var held []*sync.Mutex
	for i, needed := range stripes {
		if needed {
			s.locks[i].Lock()
			held = append(held, &s.locks[i])
		}
	}
	return func() {
		for _, mu := range held {
			mu.Unlock()
		}
	}
}

type memoryScan struct {
	ctx  context.Context
	view v2.View
	keys []id
}

func (s *Store) OpenScan(ctx context.Context, ws [8]byte) (storage.MemoryScan, error) {
	scan := &memoryScan{ctx: ctx}
	v, err := s.Pin(ctx, ws)
	if err != nil {
		return scan, emptyVaultError(err)
	}
	scan.view = v
	scan.keys, err = allIDs(v)
	if err != nil {
		scan.Close()
		return nil, err
	}
	slices.SortFunc(scan.keys, storage.CompareULIDs)
	return scan, nil
}

func (m *memoryScan) Close() {
	if m.view != nil {
		m.view.Close()
	}
}

func (m *memoryScan) Read(k id) (*storage.Engram, error) {
	if m.view == nil {
		return nil, storage.ErrNotFound
	}
	return readEngram(m.view, k)
}

func (m *memoryScan) ForEach(fn func(storage.EngramFields)) error {
	for _, k := range m.keys {
		if err := m.ctx.Err(); err != nil {
			return err
		}
		h, ok, err := m.view.Memories().GetHeader(k)
		if err != nil {
			return err
		}
		if !ok {
			continue
		}
		e := meta(h)
		fn(storage.FieldsOf(&storage.Engram{ID: k, CreatedAt: e.CreatedAt, LastAccess: e.LastAccess, State: e.State, Confidence: e.Confidence, Relevance: e.Relevance, Stability: e.Stability, AccessCount: e.AccessCount, Tags: h.Tags}))
	}
	return nil
}

func (s *Store) ScanEngramRecords(ctx context.Context, ws [8]byte, fn func(*storage.Engram) error) error {
	return s.ScanEngrams(ctx, ws, fn)
}

func (s *Store) ResetEmbeddings(ctx context.Context, ws [8]byte) (int64, error) {
	return submit[int64](s, ctx, ws, v2.PrepareResetEmbeddings(), nil)
}

func (s *Store) PurgeExpiredIdempotency(ctx context.Context, age time.Duration) (int, error) {
	view, err := s.catalog(ctx)
	if err != nil {
		return 0, err
	}
	dataset := view.Stamp().DatasetID
	rows, err := view.ListVaults()
	view.Close()
	if err != nil {
		return 0, err
	}
	total := 0
	for _, reg := range rows {
		if reg.AuthOnly {
			continue
		}
		stamp := v2.Stamp{DatasetID: dataset, VaultID: reg.VaultID, IncarnationID: reg.IncarnationID}
		n, err := submitCleanup[int](s, ctx, stamp, v2.PrepareCleanup(true, age))
		if err != nil {
			return total, err
		}
		total += n
	}
	return total, nil
}

func (s *Store) GCArchivedEdges(ctx context.Context, ws [8]byte) (int, error) {
	stamp, err := s.cleanupStamp(ctx, ws)
	if err != nil {
		return 0, emptyVaultError(err)
	}
	return submitCleanup[int](s, ctx, stamp, v2.PrepareCleanup(false, 0))
}

func (s *Store) IncrementEntityMentionCount(ctx context.Context, ws [8]byte, name string) error {
	return s.write(ctx, ws, v2.PrepareIncrementMention(name), nil)
}

func (s *Store) RelinkProspectiveIntent(ctx context.Context, ws [8]byte, old, next string) error {
	oldKey, nextKey := keys.NormalizeEntityName(old), keys.NormalizeEntityName(next)
	if oldKey == nextKey {
		return nil
	}
	rows, err := s.ListProspectiveIntents(ctx, ws, 0)
	if err != nil {
		return err
	}
	b := &StoreBatch{s: s}
	for _, r := range rows {
		changed := false
		if keys.NormalizeEntityName(r.Cue) == oldKey {
			del, err := v2.PrepareDeleteProspectiveIntent(r.Cue, r.ID)
			if err = b.add(ctx, ws, del, err); err != nil {
				return err
			}
			r.Cue = nextKey
			changed = true
		}
		for i, cue := range r.Cues {
			if keys.NormalizeEntityName(cue) == oldKey {
				r.Cues[i] = next
				changed = true
			}
		}
		if !changed {
			continue
		}
		put, err := v2.PreparePutProspectiveIntent(r)
		if err = b.add(ctx, ws, put, err); err != nil {
			return err
		}
	}
	return b.Commit()
}

func (s *Store) MergeDuplicatesLocked(ctx context.Context, ws [8]byte, c storage.DuplicateCluster) (storage.DuplicateMerge, error) {
	var result storage.DuplicateMerge
	v, err := s.Pin(ctx, ws)
	if err != nil {
		return result, err
	}
	defer v.Close()
	e, winner, err := readDuplicate(v, c.Survivor.ID)
	if err != nil {
		return result, err
	}
	if e == nil {
		return result, storage.ErrNotFound
	}
	if !unchangedDuplicate(e, c.Survivor) {
		return result, nil
	}
	old := slices.Clone(e.Tags)
	seen := map[id]bool{e.ID: true}
	var commands []v2.Prepared
	for _, scanned := range c.Duplicates {
		k := scanned.ID
		if seen[k] {
			continue
		}
		seen[k] = true
		row, member, err := readDuplicate(v, k)
		if err != nil {
			return storage.DuplicateMerge{}, err
		}
		if !unchangedDuplicate(row, scanned) {
			continue
		}
		commands = append(commands, v2.PrepareArchiveDuplicate(member))
		for _, tag := range row.Tags {
			if !slices.Contains(e.Tags, tag) {
				e.Tags = append(e.Tags, tag)
			}
		}
	}
	if len(commands) == 0 {
		return result, nil
	}
	result.Archived = len(commands)
	commands = append(commands, v2.PrepareAbsorbDuplicates(winner, uint32(result.Archived)))
	if len(e.Tags) > len(old) {
		p, err := v2.PrepareUpdateTags(e.ID, e.Tags)
		if err != nil {
			return storage.DuplicateMerge{}, err
		}
		commands = append(commands, p)
		result.Tags = &storage.TagChange{Engram: e, PreviousTags: old}
	}
	batch, err := v2.PrepareBatch(commands...)
	if err != nil {
		return storage.DuplicateMerge{}, err
	}
	if err := ctx.Err(); err != nil {
		return storage.DuplicateMerge{}, err
	}
	_, err = s.SubmitPinned(context.WithoutCancel(ctx), v.Stamp(), batch)
	if errors.Is(err, v2.ErrConflict) {
		return storage.DuplicateMerge{}, nil
	}
	if err != nil {
		return storage.DuplicateMerge{}, err
	}
	return result, nil
}

func (s *Store) RebuildFTS(ctx context.Context, ws [8]byte) (int64, error) {
	return submit[int64](s, ctx, ws, v2.PrepareRebuildFTS(), nil)
}
