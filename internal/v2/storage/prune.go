package storage

import (
	"context"

	"github.com/scrypster/muninndb/internal/v2/codec"
	"github.com/scrypster/muninndb/internal/v2/prefix"
)

type pruneCondition struct {
	maxEngrams uint64
	recordRev  uint64
	retention  bool
	cutoffNs   int64
}

func PrepareCapacityPrune(id [16]byte, rev uint64, maxEngrams int) (*PreparedHardDelete, error) {
	if maxEngrams <= 0 {
		return nil, ErrInvalidRequest
	}
	p, err := PrepareHardDelete(id)
	if err != nil {
		return nil, err
	}
	p.prune = pruneCondition{maxEngrams: uint64(maxEngrams), recordRev: rev}
	return p, nil
}

func PrepareRetentionPrune(id [16]byte, cutoffNs int64) (*PreparedHardDelete, error) {
	p, err := PrepareHardDelete(id)
	if err != nil {
		return nil, err
	}
	p.prune = pruneCondition{retention: true, cutoffNs: cutoffNs}
	return p, nil
}

func (p pruneCondition) allows(h *codec.HeaderV2, stats codec.VaultStats) bool {
	if p.retention {
		return h.HasCreatedAt() && h.CreatedAtNs < p.cutoffNs
	}
	if p.maxEngrams > 0 {
		return !h.State.IsRetired() && h.RecordRev == p.recordRev &&
			stats.Total > stats.Retired && stats.Total-stats.Retired > p.maxEngrams
	}
	return true
}

func CreatedBefore(ctx context.Context, view View, cutoffNs int64, limit int) ([][16]byte, error) {
	v := view.(*pinnedView)
	lo := prefix.VaultKindRange(prefix.VaultDerivedIndex, v.scope, prefix.KindIdxCreated).Lower
	hi := prefix.CreatedIdxKey(v.scope, cutoffNs, [16]byte{})
	var ids [][16]byte
	err := scanView(v, lo, hi, false, func(key, _ []byte) (bool, error) {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		if len(key) != len(hi) {
			return false, codec.ErrMalformedPayload
		}
		ids = append(ids, [16]byte(key[len(key)-16:]))
		return len(ids) >= limit, nil
	})
	return ids, err
}

func ScanCapacityHeaders(ctx context.Context, view View, visit func(*codec.HeaderV2)) error {
	v := view.(*pinnedView)
	r := prefix.VaultKindRange(prefix.VaultAuthoritative, v.scope, prefix.KindAuthHeaderV2)
	return scanView(v, r.Lower, r.Upper, false, func(_, raw []byte) (bool, error) {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		h, err := codec.DecodeHeaderV2(raw)
		if err != nil {
			return false, err
		}
		if !h.State.IsRetired() {
			visit(h)
		}
		return false, nil
	})
}
