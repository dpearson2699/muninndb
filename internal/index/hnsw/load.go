package hnsw

import (
	"context"
	"errors"
	"fmt"

	"github.com/cockroachdb/pebble"
	"github.com/scrypster/muninndb/internal/storage/keys"
	"github.com/scrypster/muninndb/internal/types"
)

func (idx *Index) LoadFromPebble() error {
	if err := idx.load(); err != nil {
		return err
	}
	if idx.needsBuild() {
		if err := idx.startRepair(); err != nil {
			return err
		}
		idx.waitRepair()
		if s := idx.RebuildStatus(); s.State == "failed" {
			return errors.New(s.Error)
		}
	}
	return nil
}

func (idx *Index) load() error {
	if idx.loadErrHook != nil {
		return idx.loadErrHook()
	}
	idx.persist = true
	snap := idx.db.NewSnapshot()
	defer snap.Close()
	lo := append([]byte{7}, idx.ws[:]...)
	it, err := snap.NewIter(&pebble.IterOptions{LowerBound: lo, UpperBound: keys.PrefixUpperBound(lo)})
	if err != nil {
		return err
	}
	defer it.Close()
	obsolete := idx.db.NewBatch()
	defer obsolete.Close()
	n, d := 0, 0
	for it.First(); it.Valid(); it.Next() {
		key := it.Key()
		if len(key) != 26 {
			continue
		}
		if key[25] != 0xff {
			if err := obsolete.Delete(key, nil); err != nil {
				return err
			}
			if obsolete.Count() >= 1024 {
				if err := obsolete.Commit(pebble.NoSync); err != nil {
					return err
				}
				obsolete.Reset()
			}
			continue
		}
		raw, err := it.ValueAndErr()
		if err != nil {
			return err
		}
		if len(raw) == 0 || len(raw)%4 != 0 || len(raw)/4 > 65535 {
			return errors.New("hnsw: malformed stored vector")
		}
		if err := types.CheckDim(d, len(raw)/4); err != nil {
			return fmt.Errorf("hnsw: inconsistent stored vector dimensions: %w", err)
		}
		d = len(raw) / 4
		n++
	}
	if err := it.Error(); err != nil {
		return err
	}
	if obsolete.Count() > 0 {
		if err := obsolete.Commit(pebble.NoSync); err != nil {
			return err
		}
	}
	idx.dim = d
	idx.count = n
	idx.sequence = uint64(n)
	hold := idx.budget.reserve(flatBytes(n, d))
	if hold == nil {
		idx.diskOnly = true
		idx.deferred()
		return nil
	}
	src := &GraphImage{dim: d, ids: make([][16]byte, 0, n), slots: make(map[[16]byte]uint32, n), slab: make([]float32, n*d)}
	for it.First(); it.Valid(); it.Next() {
		key := it.Key()
		if len(key) != 26 || key[25] != 0xff {
			continue
		}
		id := [16]byte(key[9:])
		slot := uint32(len(src.ids))
		src.ids = append(src.ids, id)
		src.slots[id] = slot
		raw, err := it.ValueAndErr()
		if err != nil {
			hold.release()
			return err
		}
		decodeInto(src.vector(slot), raw)
	}
	if err := it.Error(); err != nil {
		hold.release()
		return err
	}
	idx.hold.release()
	idx.hold = hold
	idx.base.Store(src)
	if n == 0 || small(n, d) && !idx.forceGraph && !idx.legacy {
		return nil
	}
	m := idx.manifest(snap)
	if m.Count == 0 || int(m.Count) > n {
		return nil
	}
	idx.sequence = max(idx.sequence, m.Sequence+1)
	edgeCount := int(m.Count) * (M0 + 1)
	p := Params{Space: idx.ws}
	for _, id := range src.ids {
		edgeCount += int(levelFor(p, id)) * (M + 1)
	}
	staging := idx.budget.reserve(loadGraphBytes(int(m.Count), n, d, edgeCount))
	if staging == nil {
		return nil
	}
	g, delta, err := idx.readGraph(snap, src, m, edgeCount)
	if err != nil || !staging.grow(g.bytes()+delta.bytes-staging.bytes) {
		staging.release()
		return nil
	}
	hold.release()
	idx.hold = staging
	idx.delta = delta
	idx.base.Store(g)
	return nil
}

func (idx *Index) scanDisk(ctx context.Context, dim int, offer func([16]byte, []float32)) error {
	lo := append([]byte{7}, idx.ws[:]...)
	it, err := idx.db.NewIter(&pebble.IterOptions{LowerBound: lo, UpperBound: keys.PrefixUpperBound(lo)})
	if err != nil {
		return err
	}
	defer it.Close()
	v := make([]float32, dim)
	for it.First(); it.Valid(); it.Next() {
		if err := ctx.Err(); err != nil {
			return err
		}
		key := it.Key()
		if len(key) != 26 || key[25] != 0xff {
			continue
		}
		id := [16]byte(key[9:])
		if idx.IsTombstoned(id) {
			continue
		}
		raw, err := it.ValueAndErr()
		if err != nil {
			return err
		}
		if len(raw) != 4*dim {
			return errors.New("hnsw: inconsistent stored vector width")
		}
		decodeInto(v, raw)
		offer(id, v)
	}
	return it.Error()
}

func (idx *Index) reload(ctx context.Context) (retry bool) {
	idx.mu.Lock()
	n, d, seq := idx.count, idx.dim, idx.sequence
	hold := idx.budget.reserve(flatBytes(n, d))
	if hold == nil {
		idx.deferred()
		idx.mu.Unlock()
		return false
	}
	idx.mu.Unlock()
	g := &GraphImage{sequence: seq, dim: d, ids: make([][16]byte, 0, n), slots: make(map[[16]byte]uint32, n), slab: make([]float32, n*d)}
	overflow := false
	err := idx.scanDisk(ctx, d, func(id [16]byte, v []float32) {
		if len(g.ids) == n {
			overflow = true
			return
		}
		slot := uint32(len(g.ids))
		g.slots[id] = slot
		g.ids = append(g.ids, id)
		copy(g.vector(slot), v)
	})
	idx.writes.Lock()
	defer idx.writes.Unlock()
	idx.mu.Lock()
	defer idx.mu.Unlock()
	if err == nil {
		err = ctx.Err()
	}
	if err == nil && seq != idx.sequence {
		hold.release()
		return true
	}
	if err == nil && (overflow || len(g.ids) != n) {
		err = errors.New("hnsw: vectors changed during reload")
	}
	if err != nil {
		hold.release()
		idx.setRepairStatus(func(s *RebuildStatus) { s.State = "failed"; s.Error = err.Error() })
		return false
	}
	idx.hold.release()
	idx.hold = hold
	idx.base.Store(g)
	idx.diskOnly = false
	idx.setRepairStatus(func(s *RebuildStatus) {
		*s = RebuildStatus{State: "done", Kind: "full", Vectors: n, Done: n, Total: n}
	})
	return false
}
