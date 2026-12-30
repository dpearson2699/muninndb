package storage

import (
	"math"

	"github.com/scrypster/muninndb/internal/v2/codec"
	"github.com/scrypster/muninndb/internal/v2/prefix"
)

func (m *viewMemories) EligibleForDedup(h *codec.HeaderV2, content string) (bool, error) {
	return m.validity().eligibleForDedup(h, content)
}

func (r validityReader) eligibleForDedup(h *codec.HeaderV2, content string) (bool, error) {
	if h.State.IsRetired() || h.HasValidUntil() || h.LineageID != [16]byte{} || h.Ownership == codec.OwnershipUpsert {
		return false, nil
	}
	explicit, err := r.explicitStart(h, content)
	return !explicit, err
}

type DuplicateVersion struct {
	ID                   [16]byte
	RecordRev, VectorSeq uint64
}

func (d DuplicateVersion) check(w *cmdScratch, scope prefix.Scope) (*codec.HeaderV2, error) {
	h, found, err := readHeaderScratch(w, scope, d.ID)
	if err != nil {
		return nil, err
	}
	if !found || h.RecordRev != d.RecordRev {
		return nil, ErrConflict
	}
	eligible, err := w.validity(scope).eligibleForDedup(h, "")
	if err != nil {
		return nil, err
	}
	if !eligible {
		return nil, ErrConflict
	}
	reader := &scratchLineageReader{scratch: w, scope: scope}
	current, err := reader.isCurrentHead(d.ID)
	if err != nil {
		return nil, err
	}
	if !current {
		return nil, ErrConflict
	}
	ptr, ok, err := scratchRow(w, prefix.ActiveSpacePtrKey(scope), codec.DecodeActiveSpacePtr)
	if err != nil {
		return nil, err
	}
	if !ok || !ptr.HasServing {
		return nil, ErrConflict
	}
	vec, ok, err := scratchRow(w, prefix.VectorKey(scope, ptr.ServingSpaceID, d.ID), codec.DecodeVector)
	if err != nil {
		return nil, err
	}
	if !ok || vec.VectorSeq != d.VectorSeq || vec.InputRev != h.InputRev {
		return nil, ErrConflict
	}
	return h, nil
}

func PrepareArchiveDuplicate(d DuplicateVersion) Prepared {
	return newMutation(cmdDomain, d, 0, func(w *cmdScratch, s prefix.Scope, now int64, d DuplicateVersion) (any, error) {
		if _, err := d.check(w, s); err != nil {
			return nil, err
		}
		state := codec.StateArchived
		return updateMeta(w, s, now, MetaUpdate{ID: d.ID, State: &state})
	})
}

func PrepareAbsorbDuplicates(d DuplicateVersion, count uint32) Prepared {
	return newMutation(cmdDomain, d, 0, func(w *cmdScratch, s prefix.Scope, now int64, d DuplicateVersion) (any, error) {
		h, err := d.check(w, s)
		if err != nil {
			return nil, err
		}
		h.AccessCount += min(count, math.MaxUint32-h.AccessCount)
		h.RecordRev++
		if err := writeHeaderScratch(w, s, h); err != nil {
			return nil, err
		}
		return h.RecordRev, appendProvenance(w, s, h.ID, codec.ProvenanceRecord{Event: "update-meta", RecordedAtNs: now})
	})
}
