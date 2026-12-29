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
	n, d := 0, 0
	for it.First(); it.Valid(); it.Next() {
		key := it.Key()
		if len(key) != 26 {
			continue
		}
		if key[25] != 0xff {
			if _, c, err := snap.Get(keys.HNSWNodeKey(idx.ws, [16]byte(key[9:]), 0xff)); err == nil {
				c.Close()
			} else if errors.Is(err, pebble.ErrNotFound) {
				if err := idx.db.Delete(key, pebble.NoSync); err != nil {
					return err
				}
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
	idx.dim = d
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
	idx.count = n
	idx.sequence = uint64(n)
	idx.hold.release()
	idx.hold = hold
	idx.base.Store(src)
	if n == 0 || small(n, d) && !idx.forceGraph && !idx.legacy {
		return nil
	}
	m := idx.manifest(snap)
	if m.Count == 0 {
		return nil
	}
	idx.sequence = max(idx.sequence, m.Sequence+1)
	staging := idx.budget.reserve(stagingBytes(n, d))
	if staging == nil {
		return nil
	}
	g, delta, err := idx.readGraph(snap, src, m)
	if err != nil {
		staging.release()
		return nil
	}
	staging.grow(g.bytes() + delta.bytes - staging.bytes)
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
