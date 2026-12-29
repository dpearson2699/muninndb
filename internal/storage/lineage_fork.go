package storage

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"math"
	"time"

	"github.com/cockroachdb/pebble"
	"github.com/scrypster/muninndb/internal/provenance"
	"github.com/scrypster/muninndb/internal/storage/erf"
	"github.com/scrypster/muninndb/internal/storage/keys"
)

func (ps *PebbleStore) LineageReadVersion(ctx context.Context) (uint64, bool) {
	token := ps.readFillToken(ctx)
	return token, token != noFillToken && token == ps.cache.guard.token()
}

var ErrForkChanged = errors.New("expected a fork with exactly the specified branches")

type ForkResolution struct {
	Root, Keep ULID
	Rivals     []ULID
	Retire     bool
}

func (ps *PebbleStore) ResolveFork(ctx context.Context, ws [8]byte, req ForkResolution) error {
	records := [][]byte{req.Root[:], req.Keep[:]}
	pairs := [][]byte{assocPairLockKey(ws, req.Keep, req.Root)}
	selected := make(map[ULID]bool, len(req.Rivals))
	for _, id := range req.Rivals {
		if id == req.Keep || id == req.Root || selected[id] {
			return ErrForkChanged
		}
		selected[id] = true
		records = append(records, id[:])
		pairs = append(pairs, assocPairLockKey(ws, id, req.Root))
	}
	unlock := ps.casLocks.lockMany(records)
	defer unlock()
	unlockPairs := ps.assocGuardLocks.lockMany(pairs)
	defer unlockPairs()

	if _, err := ps.GetEngramUncached(ctx, ws, req.Root); err != nil {
		return err
	}
	branches, err := ps.SupersedersOf(ctx, ws, req.Root)
	if err != nil {
		return err
	}
	if len(branches) < 2 {
		return ErrForkChanged
	}

	batch := ps.db.NewBatch()
	defer batch.Close()
	now := ps.now()
	visited := map[ULID]bool{req.Root: true}
	kept := false
	for _, branch := range branches {
		keep := branch == req.Keep
		kept = kept || keep
		if !keep {
			if !selected[branch] {
				return ErrForkChanged
			}
			if err := ps.withdrawSupersedes(ctx, batch, ws, branch, req.Root); err != nil {
				return err
			}
		}
		for id := branch; ; {
			if err := ctx.Err(); err != nil {
				return err
			}
			if visited[id] {
				return ErrForkChanged
			}
			visited[id] = true
			eng, err := ps.GetEngramUncached(ctx, ws, id)
			if err != nil {
				return err
			}
			next, err := ps.SupersedersOf(ctx, ws, id)
			if err != nil {
				return err
			}
			if len(next) > 1 {
				return ErrForkChanged
			}
			if keep {
				if eng.State == StateArchived || (eng.State == StateSoftDeleted && (eng.ValidUntil.IsZero() || len(next) == 0)) {
					return ErrForkChanged
				}
			} else if req.Retire || id == branch {
				if !selected[id] {
					return ErrForkChanged
				}
				delete(selected, id)
				if req.Retire {
					if err := retireForkMember(batch, ws, eng, now); err != nil {
						return err
					}
				}
				if err := auditForkMember(ctx, batch, ws, id, req, now); err != nil {
					return err
				}
			}
			if len(next) == 0 {
				break
			}
			id = next[0]
		}
	}
	if !kept || len(selected) != 0 {
		return ErrForkChanged
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return ps.commitRepairBatch(batch, pebble.Sync)
}

func (ps *PebbleStore) withdrawSupersedes(ctx context.Context, batch *pebble.Batch, ws [8]byte, src, dst ULID) error {
	iter, err := PrefixIterator(ps.db, keys.AssocFwdPrefixForID(ws, src))
	if err != nil {
		return err
	}
	defer iter.Close()
	var remaining [4]byte
	found, retained := false, false
	for iter.First(); iter.Valid(); iter.Next() {
		if err := ctx.Err(); err != nil {
			return err
		}
		k := iter.Key()
		if len(k) != 45 || ULID(k[29:]) != dst {
			continue
		}
		rel, _, _, _, _, _, _ := decodeAssocValue(iter.Value())
		if rel != RelSupersedes {
			if !retained {
				retained = true
				binary.BigEndian.PutUint32(remaining[:], math.Float32bits(keys.WeightFromComplement([4]byte(k[25:29]))))
			}
			continue
		}
		found = true
		reverse := keys.AssocRevKey(ws, dst, 0, src)
		copy(reverse[25:29], k[25:29])
		if err := batch.Delete(k, nil); err != nil {
			return err
		}
		if err := batch.Delete(reverse, nil); err != nil {
			return err
		}
	}
	if err := iter.Error(); err != nil {
		return err
	}
	if !found {
		return ErrForkChanged
	}
	index := keys.AssocWeightIndexKey(ws, src, dst)
	if retained {
		return batch.Set(index, remaining[:], nil)
	}
	return batch.Delete(index, nil)
}

func retireForkMember(batch *pebble.Batch, ws [8]byte, eng *Engram, now time.Time) error {
	if eng.State == StateArchived {
		return ErrForkChanged
	}
	if eng.State == StateSoftDeleted && !eng.ValidUntil.IsZero() {
		return nil
	}
	if err := batch.Delete(keys.StateIndexKey(ws, uint8(eng.State), eng.ID), nil); err != nil {
		return err
	}
	eng.State = StateSoftDeleted
	eng.UpdatedAt = now
	if eng.ValidUntil.IsZero() {
		eng.ValidUntil = now
	}
	raw, err := encodeRecordV2(eng)
	if err != nil {
		return err
	}
	indexState(batch, ws, eng.ID, eng.State, now)
	if err := batch.Set(keys.EngramKey(ws, eng.ID), raw, nil); err != nil {
		return err
	}
	return batch.Set(keys.MetaKey(ws, eng.ID), erf.MetaKeySlice(raw), nil)
}

func auditForkMember(ctx context.Context, batch *pebble.Batch, ws [8]byte, id ULID, req ForkResolution, now time.Time) error {
	action := "unlink"
	if req.Retire {
		action = "retire_other"
	}
	entry := provenance.ProvenanceEntry{
		Timestamp: now, Source: provenance.SourceHuman, Operation: "resolve-fork",
		Note:    action + " at " + req.Root.String() + ", kept " + req.Keep.String(),
		Details: stampWriterIdentity(ctx, &provenance.Details{EffectiveAt: &now}),
	}
	raw, err := json.Marshal(entry)
	if err != nil {
		return err
	}
	return batch.Set(keys.ProvenanceSuffixKey(ws, id, uint64(now.UnixNano()), 0), raw, nil)
}
