package storage

import (
	"context"
	"time"

	"github.com/scrypster/muninndb/internal/v2/codec"
	"github.com/scrypster/muninndb/internal/v2/prefix"
)

type pruneCondition struct {
	maxEngrams uint64
	recordRev  uint64
	hasCutoff  bool
	cutoffNs   int64
}

func PrepareCapacityPrune(id [16]byte, rev uint64, maxEngrams int, cutoff time.Time) (*PreparedHardDelete, error) {
	if maxEngrams <= 0 {
		return nil, ErrInvalidRequest
	}
	p, err := PrepareHardDelete(id)
	if err != nil {
		return nil, err
	}
	p.prune = pruneCondition{maxEngrams: uint64(maxEngrams), recordRev: rev}
	if !cutoff.IsZero() {
		p.prune.hasCutoff = true
		p.prune.cutoffNs = cutoff.UnixNano()
	}
	return p, nil
}

func PrepareRetentionPrune(id [16]byte, cutoffNs int64) (*PreparedHardDelete, error) {
	p, err := PrepareHardDelete(id)
	if err != nil {
		return nil, err
	}
	p.prune = pruneCondition{hasCutoff: true, cutoffNs: cutoffNs}
	return p, nil
}

func (p pruneCondition) allows(scratch *cmdScratch, scope prefix.Scope, h *codec.HeaderV2, stats codec.VaultStats) (bool, error) {
	if p.maxEngrams == 0 {
		return !p.hasCutoff || h.HasCreatedAt() && h.CreatedAtNs < p.cutoffNs, nil
	}
	if h.State.IsRetired() || h.RecordRev != p.recordRev ||
		stats.Total <= stats.Retired || stats.Total-stats.Retired <= p.maxEngrams {
		return false, nil
	}
	if !p.hasCutoff {
		return true, nil
	}
	r := createdBeforeRange(scope, p.cutoffNs)
	older, err := scratch.scanWindow(r.Lower, r.Upper, 1)
	return len(older) == 0, err
}

func createdBeforeRange(scope prefix.Scope, cutoffNs int64) prefix.KeyRange {
	r := prefix.VaultKindRange(prefix.VaultDerivedIndex, scope, prefix.KindIdxCreated)
	r.Upper = prefix.CreatedIdxKey(scope, cutoffNs, [16]byte{})
	return r
}

func CreatedBefore(ctx context.Context, view View, cutoffNs int64, limit int) ([][16]byte, error) {
	v := view.(*pinnedView)
	r := createdBeforeRange(v.scope, cutoffNs)
	var ids [][16]byte
	err := scanView(v, r.Lower, r.Upper, false, func(key, _ []byte) (bool, error) {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		if len(key) != len(r.Upper) {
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
