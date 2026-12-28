package storage

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"sort"

	"github.com/cockroachdb/pebble/vfs"
	"github.com/scrypster/muninndb/internal/v2/codec"
	"github.com/scrypster/muninndb/internal/v2/prefix"
)

var (
	snapshotStageMagic  = [4]byte{'M', 'S', '2', 'S'}
	snapshotStageFooter = uint32(0xFFFFFFFF)
)

const snapshotBufferBytes = 64 * 1024

type SnapshotManifest struct {
	DatasetID      [16]byte
	HistoryID      [16]byte
	Position       ReplicationPosition
	PrefixProofs   []codec.ReplicationChainProof
	EntryCount     uint64
	TotalBytes     uint64
	ContentDigest  [32]byte
	ManifestDigest [32]byte
}

func (m SnapshotManifest) ComputeManifestDigest() [32]byte {
	h := sha256.New()
	h.Write([]byte("muninn-v2-snapshot-manifest-v1"))
	h.Write(m.DatasetID[:])
	h.Write(m.HistoryID[:])
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], m.Position.Seq)
	h.Write(buf[:])
	h.Write(m.Position.Digest[:])
	binary.BigEndian.PutUint64(buf[:], m.EntryCount)
	h.Write(buf[:])
	binary.BigEndian.PutUint64(buf[:], m.TotalBytes)
	h.Write(buf[:])
	h.Write(m.ContentDigest[:])

	proofs := cloneChainProofs(m.PrefixProofs)
	sort.Slice(proofs, func(i, j int) bool {
		if proofs[i].Seq != proofs[j].Seq {
			return proofs[i].Seq < proofs[j].Seq
		}
		return proofs[i].Term < proofs[j].Term
	})
	var nBuf [4]byte
	binary.BigEndian.PutUint32(nBuf[:], uint32(len(proofs)))
	h.Write(nBuf[:])
	for _, p := range proofs {
		binary.BigEndian.PutUint64(buf[:], p.Seq)
		h.Write(buf[:])
		binary.BigEndian.PutUint64(buf[:], p.Term)
		h.Write(buf[:])
		h.Write(p.HistoryID[:])
		h.Write(p.PrevDigest[:])
		h.Write(p.EntryDigest[:])
	}
	var sum [32]byte
	h.Sum(sum[:0])
	return sum
}

func computeSnapshotContentDigest(datasetID, historyID [16]byte, pos ReplicationPosition, entryCount, totalBytes uint64, kvDigest [32]byte) [32]byte {
	h := sha256.New()
	h.Write([]byte("muninn-v2-snapshot-content-v1"))
	h.Write(datasetID[:])
	h.Write(historyID[:])
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], pos.Seq)
	h.Write(buf[:])
	h.Write(pos.Digest[:])
	binary.BigEndian.PutUint64(buf[:], entryCount)
	h.Write(buf[:])
	binary.BigEndian.PutUint64(buf[:], totalBytes)
	h.Write(buf[:])
	h.Write(kvDigest[:])
	var sum [32]byte
	h.Sum(sum[:0])
	return sum
}

func writeKVToHash(h io.Writer, key, value []byte) {
	var lenBuf [4]byte
	binary.BigEndian.PutUint32(lenBuf[:], uint32(len(key)))
	_, _ = h.Write(lenBuf[:])
	_, _ = h.Write(key)
	binary.BigEndian.PutUint32(lenBuf[:], uint32(len(value)))
	_, _ = h.Write(lenBuf[:])
	_, _ = h.Write(value)
}

func BuildSnapshotManifest(datasetID, historyID [16]byte, pos ReplicationPosition, proofs []codec.ReplicationChainProof, entries []KV) SnapshotManifest {
	sorted := make([]KV, len(entries))
	copy(sorted, entries)
	sort.Slice(sorted, func(i, j int) bool {
		return bytes.Compare(sorted[i].Key, sorted[j].Key) < 0
	})
	kvHasher := sha256.New()
	var totalBytes uint64
	for _, kv := range sorted {
		writeKVToHash(kvHasher, kv.Key, kv.Value)
		totalBytes += uint64(len(kv.Key)) + uint64(len(kv.Value))
	}
	var kvSum [32]byte
	kvHasher.Sum(kvSum[:0])

	m := SnapshotManifest{
		DatasetID:     datasetID,
		HistoryID:     historyID,
		Position:      pos,
		PrefixProofs:  cloneChainProofs(proofs),
		EntryCount:    uint64(len(sorted)),
		TotalBytes:    totalBytes,
		ContentDigest: computeSnapshotContentDigest(datasetID, historyID, pos, uint64(len(sorted)), totalBytes, kvSum),
	}
	m.ManifestDigest = m.ComputeManifestDigest()
	return m
}

type SnapshotIterator interface {
	Next() (KV, bool, error)
	Close() error
}

type sliceSnapshotIterator struct {
	entries []KV
	idx     int
}

func NewSliceSnapshotIterator(entries []KV) SnapshotIterator {
	return &sliceSnapshotIterator{entries: entries}
}

func (it *sliceSnapshotIterator) Next() (KV, bool, error) {
	if it.idx >= len(it.entries) {
		return KV{}, false, nil
	}
	kv := it.entries[it.idx]
	it.idx++
	return kv, true, nil
}

func (it *sliceSnapshotIterator) Close() error {
	return nil
}

type VerifiedSnapshot struct {
	verified bool
	manifest SnapshotManifest
	fs       vfs.FS
	path     string
	cleanup  bool
}

func (v *VerifiedSnapshot) Manifest() SnapshotManifest {
	if v == nil {
		return SnapshotManifest{}
	}
	return cloneSnapshotManifest(v.manifest)
}

func (v *VerifiedSnapshot) OpenIterator() (SnapshotIterator, error) {
	if v == nil || !v.verified || v.fs == nil || v.path == "" {
		return nil, ErrReplicationDigest
	}
	f, err := v.fs.Open(v.path)
	if err != nil {
		return nil, err
	}
	br := bufio.NewReaderSize(f, snapshotBufferBytes)
	var magic [4]byte
	if _, err := io.ReadFull(br, magic[:]); err != nil {
		_ = f.Close()
		return nil, ErrReplicationDigest
	}
	if magic != snapshotStageMagic {
		_ = f.Close()
		return nil, ErrReplicationDigest
	}
	return &stagedFileIterator{
		file:     f,
		reader:   br,
		kvHasher: sha256.New(),
	}, nil
}

func (v *VerifiedSnapshot) Close() error {
	if v == nil {
		return nil
	}
	if v.cleanup && v.fs != nil && v.path != "" {
		v.cleanup = false
		return v.fs.Remove(v.path)
	}
	return nil
}

type stagedFileIterator struct {
	file     vfs.File
	reader   *bufio.Reader
	kvHasher interface {
		io.Writer
		Sum([]byte) []byte
	}
	done   bool
	closed bool
}

func (it *stagedFileIterator) Next() (KV, bool, error) {
	if it.done {
		return KV{}, false, nil
	}
	var hdr [4]byte
	if _, err := io.ReadFull(it.reader, hdr[:]); err != nil {
		return KV{}, false, ErrReplicationDigest
	}
	kLen := binary.BigEndian.Uint32(hdr[:])
	if kLen == snapshotStageFooter {
		var wantSum [32]byte
		if _, err := io.ReadFull(it.reader, wantSum[:]); err != nil {
			return KV{}, false, ErrReplicationDigest
		}
		var extra [1]byte
		if n, err := it.reader.Read(extra[:]); n > 0 || (err != nil && !errors.Is(err, io.EOF)) {
			return KV{}, false, ErrReplicationDigest
		}
		var gotSum [32]byte
		it.kvHasher.Sum(gotSum[:0])
		if gotSum != wantSum {
			return KV{}, false, ErrReplicationDigest
		}
		it.done = true
		return KV{}, false, nil
	}
	if _, err := io.ReadFull(it.reader, hdr[:]); err != nil {
		return KV{}, false, ErrReplicationDigest
	}
	vLen := binary.BigEndian.Uint32(hdr[:])
	if int64(kLen)+int64(vLen) > DefaultMaxSingleCommandBytes {
		return KV{}, false, ErrTooLarge
	}
	k := make([]byte, kLen)
	if _, err := io.ReadFull(it.reader, k); err != nil {
		return KV{}, false, ErrReplicationDigest
	}
	val := make([]byte, vLen)
	if _, err := io.ReadFull(it.reader, val); err != nil {
		return KV{}, false, ErrReplicationDigest
	}
	writeKVToHash(it.kvHasher, k, val)
	return KV{Key: k, Value: val}, true, nil
}

func (it *stagedFileIterator) Close() error {
	if it.closed {
		return nil
	}
	it.closed = true
	return it.file.Close()
}

func StageSnapshot(ctx context.Context, manifest SnapshotManifest, iter SnapshotIterator, stagingFS vfs.FS, stagingPath string) (*VerifiedSnapshot, error) {
	if iter == nil {
		return nil, ErrInvalidRequest
	}
	defer func() { _ = iter.Close() }()

	if err := validateSnapshotManifestHeader(manifest); err != nil {
		return nil, err
	}

	fs, path, f, err := createStagedSnapshotFile(stagingFS, stagingPath)
	if err != nil {
		return nil, err
	}
	cleanupFile := func() {
		_ = f.Close()
		_ = fs.Remove(path)
	}

	bw := bufio.NewWriterSize(f, snapshotBufferBytes)
	if _, err := bw.Write(snapshotStageMagic[:]); err != nil {
		cleanupFile()
		return nil, err
	}

	kvHasher := sha256.New()
	var prevKey []byte
	var entryCount uint64
	var dataEntryCount uint64
	var totalBytes uint64
	var lenBuf [8]byte

	for {
		if err := ctx.Err(); err != nil {
			cleanupFile()
			return nil, err
		}
		kv, ok, err := iter.Next()
		if err != nil {
			cleanupFile()
			return nil, err
		}
		if !ok {
			break
		}
		if int64(len(kv.Key))+int64(len(kv.Value)) > DefaultMaxSingleCommandBytes {
			cleanupFile()
			return nil, ErrTooLarge
		}
		if prevKey != nil && bytes.Compare(prevKey, kv.Key) >= 0 {
			cleanupFile()
			return nil, ErrReplicationDigest
		}
		if err := codec.ValidateKeyAndEnvelope(kv.Key, kv.Value); err != nil {
			cleanupFile()
			return nil, err
		}
		if kv.Key[0] != prefix.Replication {
			dsID, hasDS := prefix.KeyDatasetID(kv.Key)
			if !hasDS || dsID != manifest.DatasetID {
				cleanupFile()
				return nil, ErrReplicationDigest
			}
			dataEntryCount++
		}
		writeKVToHash(kvHasher, kv.Key, kv.Value)
		binary.BigEndian.PutUint32(lenBuf[0:4], uint32(len(kv.Key)))
		binary.BigEndian.PutUint32(lenBuf[4:8], uint32(len(kv.Value)))
		if _, err := bw.Write(lenBuf[:]); err != nil {
			cleanupFile()
			return nil, err
		}
		if _, err := bw.Write(kv.Key); err != nil {
			cleanupFile()
			return nil, err
		}
		if _, err := bw.Write(kv.Value); err != nil {
			cleanupFile()
			return nil, err
		}
		prevKey = append(prevKey[:0], kv.Key...)
		entryCount++
		totalBytes += uint64(len(kv.Key)) + uint64(len(kv.Value))
	}

	if manifest.Position.Seq > 0 && dataEntryCount == 0 {
		cleanupFile()
		return nil, ErrReplicationDigest
	}
	var kvSum [32]byte
	kvHasher.Sum(kvSum[:0])
	gotContentDigest := computeSnapshotContentDigest(
		manifest.DatasetID,
		manifest.HistoryID,
		manifest.Position,
		entryCount,
		totalBytes,
		kvSum,
	)
	if entryCount != manifest.EntryCount || totalBytes != manifest.TotalBytes || gotContentDigest != manifest.ContentDigest {
		cleanupFile()
		return nil, ErrReplicationDigest
	}

	binary.BigEndian.PutUint32(lenBuf[0:4], snapshotStageFooter)
	if _, err := bw.Write(lenBuf[0:4]); err != nil {
		cleanupFile()
		return nil, err
	}
	if _, err := bw.Write(kvSum[:]); err != nil {
		cleanupFile()
		return nil, err
	}
	if err := bw.Flush(); err != nil {
		cleanupFile()
		return nil, err
	}
	if err := f.Sync(); err != nil {
		cleanupFile()
		return nil, err
	}
	if err := f.Close(); err != nil {
		_ = fs.Remove(path)
		return nil, err
	}

	return &VerifiedSnapshot{
		verified: true,
		manifest: cloneSnapshotManifest(manifest),
		fs:       fs,
		path:     path,
		cleanup:  true,
	}, nil
}

func validateSnapshotManifestHeader(m SnapshotManifest) error {
	var zero16 [16]byte
	var zero32 [32]byte
	if m.DatasetID == zero16 || m.HistoryID == zero16 || m.ContentDigest == zero32 {
		return ErrReplicationDigest
	}
	if m.Position.Seq > 0 && (m.Position.Digest == zero32 || m.EntryCount == 0) {
		return ErrReplicationDigest
	}
	if m.ManifestDigest != m.ComputeManifestDigest() {
		return ErrReplicationDigest
	}
	return nil
}

func verifySnapshotPrefixProofs(m SnapshotManifest, localHeadSeq uint64, localHeadDigest [32]byte, hasRecovery bool, allowRollback bool) error {
	var zero32 [32]byte
	bySeq := make(map[uint64]codec.ReplicationChainProof, len(m.PrefixProofs))
	for _, p := range m.PrefixProofs {
		if p.Seq == 0 || p.Term == 0 || p.HistoryID != m.HistoryID || p.EntryDigest == zero32 {
			return ErrReplicationDigest
		}
		if existing, dup := bySeq[p.Seq]; dup {
			if existing != p {
				return ErrReplicationDigest
			}
			continue
		}
		bySeq[p.Seq] = p
	}
	if m.Position.Seq > 0 {
		headProof, ok := bySeq[m.Position.Seq]
		if !ok || headProof.EntryDigest != m.Position.Digest {
			return ErrReplicationDigest
		}
	}
	if localHeadSeq == 0 || allowRollback {
		return nil
	}
	if m.Position.Seq < localHeadSeq {
		return ErrReplicationSequence
	}
	if m.Position.Seq == localHeadSeq {
		if !hasRecovery {
			return ErrReplicationSequence
		}
		if m.Position.Digest != localHeadDigest {
			return ErrReplicationDigest
		}
		return nil
	}
	prev, ok := bySeq[localHeadSeq]
	if !ok || prev.EntryDigest != localHeadDigest {
		return ErrReplicationDigest
	}
	for seq := localHeadSeq + 1; seq <= m.Position.Seq; seq++ {
		cur, ok := bySeq[seq]
		if !ok {
			return ErrReplicationDigest
		}
		if cur.PrevDigest != prev.EntryDigest || cur.Term < prev.Term {
			return ErrReplicationDigest
		}
		prev = cur
	}
	if prev.EntryDigest != m.Position.Digest {
		return ErrReplicationDigest
	}
	return nil
}

func createStagedSnapshotFile(stagingFS vfs.FS, stagingPath string) (vfs.FS, string, vfs.File, error) {
	if stagingFS == nil {
		tmp, err := os.CreateTemp("", "muninn-v2-snap-*")
		if err != nil {
			return nil, "", nil, err
		}
		name := tmp.Name()
		if err := tmp.Close(); err != nil {
			_ = os.Remove(name)
			return nil, "", nil, err
		}
		f, err := vfs.Default.Create(name)
		if err != nil {
			_ = os.Remove(name)
			return nil, "", nil, err
		}
		return vfs.Default, name, f, nil
	}
	if stagingPath == "" {
		return nil, "", nil, ErrInvalidRequest
	}
	f, err := stagingFS.Create(stagingPath)
	if err != nil {
		return nil, "", nil, err
	}
	return stagingFS, stagingPath, f, nil
}

func cloneChainProofs(in []codec.ReplicationChainProof) []codec.ReplicationChainProof {
	if len(in) == 0 {
		return nil
	}
	out := make([]codec.ReplicationChainProof, len(in))
	copy(out, in)
	return out
}

func cloneSnapshotManifest(m SnapshotManifest) SnapshotManifest {
	m.PrefixProofs = cloneChainProofs(m.PrefixProofs)
	return m
}

func (s *Store) stageExportFile() (vfs.FS, string, vfs.File, error) {
	if s.customFS {
		memFS := vfs.NewMem()
		name := fmt.Sprintf("snap-export-%d", s.snapStageSeq.Add(1))
		return createStagedSnapshotFile(memFS, name)
	}
	return createStagedSnapshotFile(nil, "")
}
