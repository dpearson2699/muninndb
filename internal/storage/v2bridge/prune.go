package v2bridge

import (
	"cmp"
	"context"
	"slices"
	"time"

	"github.com/scrypster/muninndb/internal/storage"
	"github.com/scrypster/muninndb/internal/v2/codec"
	v2 "github.com/scrypster/muninndb/internal/v2/storage"
)

func (s *Store) RetentionCandidates(ctx context.Context, ws [8]byte, cutoff time.Time, limit int) (storage.PruneBatch, error) {
	var batch storage.PruneBatch
	v, err := s.Pin(ctx, ws)
	if err != nil {
		return batch, emptyVaultError(err)
	}
	defer v.Close()
	keys, err := v.Memories().CreatedBefore(ctx, cutoff.UnixNano(), limit)
	if err != nil {
		return batch, err
	}
	for _, key := range keys {
		batch.Candidates = append(batch.Candidates, storage.PruneCandidate{ID: key})
	}
	stamp := v.Stamp()
	batch.Delete = func(ctx context.Context, c storage.PruneCandidate) (bool, error) {
		cmd, err := v2.PrepareRetentionPrune(c.ID, cutoff.UnixNano())
		return s.prune(ctx, stamp, cmd, err)
	}
	return batch, nil
}

func (s *Store) CapacityCandidates(ctx context.Context, ws [8]byte, maxEngrams int, cutoff time.Time) (storage.PruneBatch, error) {
	var batch storage.PruneBatch
	v, err := s.Pin(ctx, ws)
	if err != nil {
		return batch, emptyVaultError(err)
	}
	defer v.Close()
	stats, err := v.Stats()
	if err != nil {
		return batch, err
	}
	live := int(stats.Total) - int(stats.Retired)
	if live <= maxEngrams {
		return batch, nil
	}
	if !cutoff.IsZero() {
		older, err := v.Memories().CreatedBefore(ctx, cutoff.UnixNano(), 1)
		if err != nil || len(older) > 0 {
			return batch, err
		}
	}
	batch.Excess = live - maxEngrams
	err = v.Memories().ScanCapacityHeaders(ctx, func(h *codec.HeaderV2) {
		m := meta(h)
		if m.EffectiveImportance() >= storage.HighImportanceFloor {
			batch.Exempted++
			return
		}
		batch.Candidates = append(batch.Candidates, storage.PruneCandidate{
			ID: h.ID, RecordRev: h.RecordRev, Relevance: m.Relevance,
			LastAccess: m.LastAccess, AccessCount: m.AccessCount,
		})
	})
	if err != nil {
		return storage.PruneBatch{}, err
	}
	if len(batch.Candidates)+batch.Exempted != live {
		return storage.PruneBatch{}, v2.ErrConflict
	}
	slices.SortStableFunc(batch.Candidates, func(a, b storage.PruneCandidate) int {
		return cmp.Compare(a.Relevance, b.Relevance)
	})
	batch.Candidates = take(batch.Candidates, 2*batch.Excess)
	stamp := v.Stamp()
	batch.Delete = func(ctx context.Context, c storage.PruneCandidate) (bool, error) {
		cmd, err := v2.PrepareCapacityPrune(c.ID, c.RecordRev, maxEngrams, cutoff)
		return s.prune(ctx, stamp, cmd, err)
	}
	return batch, nil
}

func (s *Store) prune(ctx context.Context, stamp v2.Stamp, cmd *v2.PreparedHardDelete, err error) (bool, error) {
	if err != nil {
		return false, err
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	commit, err := s.SubmitPinned(context.WithoutCancel(ctx), stamp, cmd)
	if err != nil {
		return false, err
	}
	return commit.Result.(v2.HardDeleteResult).Deleted, nil
}
