package v2bridge

import (
	"context"
	"slices"
	"time"

	"github.com/scrypster/muninndb/internal/storage"
	v2 "github.com/scrypster/muninndb/internal/v2/storage"
)

func (s *Store) CommitConsolidation(ctx context.Context, ws [8]byte, inputs []id, merged *storage.Engram, at time.Time) error {
	snap, ok := ctx.Value(snapshotKey{}).(readSnapshot)
	if !ok || snap.store != s || snap.ws != ws || snap.view == nil {
		return storage.ErrConflict
	}
	b := &StoreBatch{s: s}
	if merged.ID == (id{}) {
		merged.CreatedAt = at
		merged.DedupMode = storage.DedupIndependent
		if err := b.WriteEngram(ctx, ws, merged); err != nil {
			return err
		}
	} else if !slices.Contains(inputs, merged.ID) {
		return storage.ErrConflict
	}
	keys := make([][16]byte, len(inputs))
	for i, key := range inputs {
		keys[i] = key
	}
	join, err := v2.PrepareConsolidateInto(snap.view, keys, merged.ID, at.UnixNano())
	if err != nil {
		return err
	}
	cmd, err := v2.PrepareBatch(append(b.commands, join)...)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	_, err = s.SubmitPinned(context.WithoutCancel(ctx), snap.view.Stamp(), cmd)
	return err
}
