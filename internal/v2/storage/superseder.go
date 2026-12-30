package storage

import (
	"errors"
	"strings"

	"github.com/cockroachdb/pebble"
	"github.com/scrypster/muninndb/internal/v2/codec"
	"github.com/scrypster/muninndb/internal/v2/prefix"
)

func (r *viewRelations) HasSuperseder(id [16]byte) (bool, error) {
	return scanSuperseders(r.root.snap, prefix.AssocRevSortedPrefix(r.scope, id), nil)
}

func (r *scratchLineageReader) hasSuperseder(id [16]byte) (bool, error) {
	lo := prefix.AssocRevSortedPrefix(r.scope, id)
	target := string(lo)
	for key := range r.scratch.sets {
		if !strings.HasPrefix(key, target) {
			continue
		}
		found, err := supersedesKey([]byte(key))
		if err != nil || found {
			return found, err
		}
	}
	return scanSuperseders(r.scratch.base, lo, r.scratch)
}

func scanSuperseders(reader pebble.Reader, lo []byte, staged *cmdScratch) (bool, error) {
	it, err := reader.NewIter(&pebble.IterOptions{LowerBound: lo, UpperBound: prefix.PrefixUpperBound(lo)})
	if err != nil {
		return false, err
	}
	for it.First(); it.Valid(); it.Next() {
		found, err := supersedesKey(it.Key())
		if err != nil {
			_ = it.Close()
			return false, err
		}
		if !found {
			continue
		}
		if staged != nil {
			if _, deleted := staged.deletes[string(it.Key())]; deleted || staged.inDeletedRange(it.Key()) {
				continue
			}
		}
		return true, it.Close()
	}
	return false, errors.Join(it.Error(), it.Close())
}

func supersedesKey(key []byte) (bool, error) {
	_, _, _, rel, _, err := prefix.ParseAssocRevSortedKey(key)
	return codec.RelType(rel) == codec.RelSupersedes, err
}
