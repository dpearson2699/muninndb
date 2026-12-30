package storage

import (
	"errors"
	"strings"

	"github.com/cockroachdb/pebble"
	"github.com/scrypster/muninndb/internal/v2/codec"
	"github.com/scrypster/muninndb/internal/v2/lineage"
	"github.com/scrypster/muninndb/internal/v2/prefix"
)

func (r *viewRelations) HasSuperseder(id [16]byte) (bool, error) {
	_, found, err := scanSuperseders(r.root.snap, prefix.AssocRevSortedPrefix(r.scope, id), nil, [16]byte{})
	return found, err
}

func (r *scratchLineageReader) hasSuperseder(id [16]byte) (bool, error) {
	_, found, err := r.supersederExcept(id, [16]byte{})
	return found, err
}

func (r *scratchLineageReader) supersederExcept(id, except [16]byte) ([16]byte, bool, error) {
	lo := prefix.AssocRevSortedPrefix(r.scope, id)
	return scanSuperseders(r.scratch.base, lo, r.scratch, except)
}

func scanSuperseders(reader pebble.Reader, lo []byte, staged *cmdScratch, except [16]byte) ([16]byte, bool, error) {
	match := func(key []byte) ([16]byte, bool, error) {
		_, _, _, rel, src, err := prefix.ParseAssocRevSortedKey(key)
		return src, codec.RelType(rel) == codec.RelSupersedes && src != except, err
	}
	if staged != nil {
		target := string(lo)
		for key := range staged.sets {
			if !strings.HasPrefix(key, target) {
				continue
			}
			if src, found, err := match([]byte(key)); err != nil || found {
				return src, found, err
			}
		}
	}
	it, err := reader.NewIter(&pebble.IterOptions{LowerBound: lo, UpperBound: prefix.PrefixUpperBound(lo)})
	if err != nil {
		return [16]byte{}, false, err
	}
	for it.First(); it.Valid(); it.Next() {
		if staged != nil {
			if _, deleted := staged.deletes[string(it.Key())]; deleted || staged.inDeletedRange(it.Key()) {
				continue
			}
		}
		if src, found, err := match(it.Key()); err != nil || found {
			return src, found, errors.Join(err, it.Close())
		}
	}
	return [16]byte{}, false, errors.Join(it.Error(), it.Close())
}

func (r *scratchLineageReader) declare(gate *lineage.VisibilityGate, req lineage.DeclareRequest) (lineage.Plan, error) {
	return r.declareWith(r, gate, req)
}

func (r *scratchLineageReader) declareWith(reader lineage.StoreReader, gate *lineage.VisibilityGate, req lineage.DeclareRequest) (lineage.Plan, error) {
	plan, metadataErr := lineage.Declare(reader, gate, req)
	h := req.SuccessorHeader
	keyed := req.Kind == codec.SupersedeKindInline && len(req.PredecessorIDs) == 1 && h != nil && h.Ownership == codec.OwnershipUpsert
	if metadataErr != nil {
		var stale *lineage.SupersededError
		if !keyed || !errors.As(metadataErr, &stale) || stale.Conflicted || stale.TargetID != req.PredecessorIDs[0] {
			return lineage.Plan{}, metadataErr
		}
	}
	if stale, err := r.hasSuperseder(req.SuccessorID); err != nil {
		return lineage.Plan{}, err
	} else if stale {
		return lineage.Plan{}, &lineage.SupersededError{TargetID: req.SuccessorID}
	}
	var except [16]byte
	if req.Kind == codec.SupersedeKindLink {
		except = req.SuccessorID
	}
	for _, pred := range req.PredecessorIDs {
		succ, found, err := r.supersederExcept(pred, except)
		if err != nil {
			return lineage.Plan{}, err
		}
		if !found {
			continue
		}
		if keyed {
			repeated, err := r.repeatedSupersession(pred, succ, h.OwnerHash, metadataErr != nil)
			if err != nil {
				return lineage.Plan{}, err
			}
			if repeated {
				return lineage.Plan{NoOp: true}, nil
			}
		}
		return lineage.Plan{}, &lineage.SupersededError{TargetID: pred}
	}
	return plan, metadataErr
}

func (r *scratchLineageReader) repeatedSupersession(pred, succ [16]byte, key [32]byte, declared bool) (bool, error) {
	previous, ok, err := r.GetHeader(succ)
	if err != nil || !ok {
		return false, err
	}
	if !previous.HasOwnerHash || previous.OwnerHash != key ||
		(previous.Ownership != codec.OwnershipUpsert && previous.Ownership != codec.OwnershipFormer) {
		return false, nil
	}
	if declared {
		if _, found, err := r.GetSupersedeDecl(pred, succ); err != nil || !found {
			return false, err
		}
	}
	_, rival, err := r.supersederExcept(pred, succ)
	return !rival, err
}
