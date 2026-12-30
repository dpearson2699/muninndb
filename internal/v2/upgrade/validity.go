package upgrade

import (
	"bytes"
	"errors"

	"github.com/cockroachdb/pebble"
	v1 "github.com/scrypster/muninndb/internal/prefix"
	"github.com/scrypster/muninndb/internal/storage/erf"
	"github.com/scrypster/muninndb/internal/storage/keys"
	"github.com/scrypster/muninndb/internal/v2/codec"
	"github.com/scrypster/muninndb/internal/v2/prefix"
	"github.com/scrypster/muninndb/internal/v2/storage"
)

type importedValidity struct {
	source *frozen
	db     *pebble.DB
	vaults map[prefix.Scope][8]byte
}

func (g *guard) openImportedValidity(dataset [16]byte) (storage.ImportedValidity, error) {
	if g.source == nil {
		return nil, nil
	}
	db, err := g.source.open(true)
	if err != nil {
		return nil, err
	}
	it, err := db.NewIter(&pebble.IterOptions{LowerBound: []byte{v1.Engram}, UpperBound: []byte{v1.Engram + 1}})
	if err != nil {
		return nil, errors.Join(err, db.Close())
	}
	vaults := make(map[prefix.Scope][8]byte)
	for ok := it.First(); ok; {
		key := it.Key()
		if len(key) != 25 {
			ok = it.Next()
			continue
		}
		ws := [8]byte(key[1:9])
		vaults[importedScope(dataset, ws)] = ws
		ok = it.SeekGE(keys.PrefixUpperBound(key[:9]))
	}
	if err := it.Close(); err != nil {
		return nil, errors.Join(err, db.Close())
	}
	reader := &importedValidity{source: g.source, db: db, vaults: vaults}
	g.source = nil
	return reader, nil
}

func (r *importedValidity) Close() error {
	return errors.Join(r.db.Close(), r.source.close())
}

func (r *importedValidity) OmittedStart(stamp storage.Stamp, h *codec.HeaderV2, content string) (bool, error) {
	if h.Ownership != codec.OwnershipContent || !h.HasOwnerHash {
		return false, nil
	}
	scope := prefix.Scope{DatasetID: stamp.DatasetID, VaultID: stamp.VaultID, IncarnationID: stamp.IncarnationID}
	ws, ok := r.vaults[scope]
	if !ok {
		return false, nil
	}
	owner, err := get(r.db, keys.ContentHashKey(ws, h.OwnerHash))
	if errors.Is(err, pebble.ErrNotFound) {
		return false, nil
	}
	if err != nil || !bytes.Equal(owner, h.ID[:]) {
		return false, err
	}
	raw, closer, err := r.db.Get(keys.EngramKey(ws, h.ID))
	if errors.Is(err, pebble.ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	e, err := erf.DecodeForImportAt(h.ID, raw)
	if err := errors.Join(err, closer.Close()); err != nil {
		return false, err
	}
	return e.ValidFrom.IsZero() && !e.CreatedAt.IsZero() && e.CreatedAt.UnixNano() == h.CreatedAtNs && e.Content == content, nil
}
