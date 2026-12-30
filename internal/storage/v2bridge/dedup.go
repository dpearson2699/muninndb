package v2bridge

import (
	"slices"

	"github.com/scrypster/muninndb/internal/storage"
	"github.com/scrypster/muninndb/internal/v2/codec"
	v2 "github.com/scrypster/muninndb/internal/v2/storage"
)

func readDuplicate(v v2.View, key id) (*storage.Engram, v2.DuplicateVersion, error) {
	h, body, found, err := v.Memories().Get(key)
	if err != nil || !found {
		return nil, v2.DuplicateVersion{}, err
	}
	row := record(h, body)
	eligible, err := v.Memories().EligibleForDedup(h, body)
	if err != nil || !eligible {
		return row, v2.DuplicateVersion{}, err
	}
	vec, found, err := servingVector(v, key)
	if err != nil {
		return nil, v2.DuplicateVersion{}, err
	}
	if found {
		current, err := v2.IsCurrentHead(v, key)
		if err != nil || !current {
			return row, v2.DuplicateVersion{}, err
		}
		row.Embedding = vec.Float32
		if vec.Codec == codec.VectorCodecLegacyInt8Affine {
			row.Embedding = vec.ToFloat32()
		}
	}
	return row, v2.DuplicateVersion{ID: key, RecordRev: h.RecordRev, VectorSeq: vec.VectorSeq}, nil
}

func unchangedDuplicate(row, scanned *storage.Engram) bool {
	return row != nil && len(row.Embedding) != 0 &&
		row.Concept == scanned.Concept && row.Content == scanned.Content &&
		row.Confidence == scanned.Confidence && row.Relevance == scanned.Relevance &&
		row.State == scanned.State && row.MemoryType == scanned.MemoryType &&
		row.Trust == scanned.Trust && row.Importance == scanned.Importance &&
		slices.Equal(row.Embedding, scanned.Embedding)
}
