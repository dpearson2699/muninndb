package storage

import (
	"errors"

	"github.com/cockroachdb/pebble"
	"github.com/scrypster/muninndb/internal/v2/codec"
	"github.com/scrypster/muninndb/internal/v2/prefix"
)

const (
	CopyEvent              = "copy"
	CopyImplicitStartEvent = "copy-implicit-start"
)

func isCopy(event string) bool {
	return event == CopyEvent || event == CopyImplicitStartEvent
}

func implicitStart(event string, atCreation bool) bool {
	return event == CopyImplicitStartEvent || (event == "evolve" && atCreation)
}

type validityReader struct {
	scope          prefix.Scope
	reader         pebble.Reader
	staged         *cmdScratch
	imported       ImportedValidity
	logicalDataset [16]byte
}

func (m *viewMemories) validity() validityReader {
	return validityReader{scope: m.scope, reader: m.root.snap, imported: m.store.importedValidity, logicalDataset: m.root.datasetID}
}

func (w *cmdScratch) validity(scope prefix.Scope) validityReader {
	return validityReader{scope: scope, reader: w.base, staged: w, imported: w.importedValidity, logicalDataset: w.logicalDataset}
}

func decodeOrigin(key, raw []byte) (codec.ProvenanceRecord, bool, error) {
	row, err := codec.DecodeDomainRow(key, raw, codec.DecodeProvenance)
	return row, isCopy(row.Event) || row.Event == "create" || row.Event == "evolve", err
}

func (r validityReader) origin(id [16]byte) ([]byte, codec.ProvenanceRecord, error) {
	lo := prefix.ProvenanceEngramPrefix(r.scope, id)
	if r.staged != nil {
		for _, key := range r.staged.groupedKeys[string(lo)] {
			if raw, exists := r.staged.sets[key]; exists {
				if row, found, err := decodeOrigin([]byte(key), raw); err != nil || found {
					return []byte(key), row, err
				}
			}
		}
	}
	it, err := r.reader.NewIter(&pebble.IterOptions{LowerBound: lo, UpperBound: prefix.PrefixUpperBound(lo)})
	if err != nil {
		return nil, codec.ProvenanceRecord{}, err
	}
	for ok := it.First(); ok; ok = it.Next() {
		if r.staged != nil {
			if _, deleted := r.staged.deletes[string(it.Key())]; deleted || r.staged.inDeletedRange(it.Key()) {
				continue
			}
		}
		if row, found, err := decodeOrigin(it.Key(), it.Value()); err != nil || found {
			return cloneBytesExact(it.Key()), row, errors.Join(err, it.Close())
		}
	}
	return nil, codec.ProvenanceRecord{}, errors.Join(it.Error(), it.Close())
}

func (r validityReader) importedOmittedStart(h *codec.HeaderV2, content string) (bool, error) {
	if r.imported == nil || h.Ownership != codec.OwnershipContent || !h.HasValidFrom() || !h.HasCreatedAt() || h.ValidFromNs != h.CreatedAtNs {
		return false, nil
	}
	if r.staged != nil && content == "" {
		body, found, err := scratchRow(r.staged, prefix.BodyV2Key(r.scope, h.ID), codec.DecodeBodyV2)
		if err != nil || !found {
			return false, err
		}
		content = string(body.Content)
	}
	stamp := Stamp{DatasetID: r.logicalDataset, VaultID: r.scope.VaultID, IncarnationID: r.scope.IncarnationID}
	return r.imported.OmittedStart(stamp, h, content)
}

func (r validityReader) explicitStart(h *codec.HeaderV2, content string) (bool, error) {
	if !h.HasValidFrom() {
		return false, nil
	}
	origin, row, err := r.origin(h.ID)
	if err != nil {
		return false, err
	}
	evolved := h.LineageID != [16]byte{}
	if !evolved && row.Event == "evolve" && r.staged != nil {
		_, evolved = r.staged.sets[string(origin)]
	}
	atCreation := evolved && h.HasCreatedAt() && h.ValidFromNs == h.CreatedAtNs
	if implicitStart(row.Event, atCreation) {
		return false, nil
	}
	omitted, err := r.importedOmittedStart(h, content)
	return !omitted, err
}

func (m *viewMemories) ContentValidFrom(h *codec.HeaderV2, content string) (int64, bool, error) {
	explicit, err := m.validity().explicitStart(h, content)
	if err != nil || !explicit {
		return 0, false, err
	}
	return h.ValidFromNs, true, nil
}
