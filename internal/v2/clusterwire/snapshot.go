package clusterwire

import (
	"context"
	"crypto/hmac"
	"encoding/binary"
	"io"
	"iter"

	"github.com/scrypster/muninndb/internal/v2/replication"
)

type chain struct {
	key, tag replication.Digest
}

func (c *chain) write(w io.Writer, b []byte) error {
	c.tag = mac(c.key, c.tag[:], b)
	header := binary.BigEndian.AppendUint32(nil, uint32(len(b)))
	header = append(header, c.tag[:]...)
	if _, err := w.Write(header); err != nil {
		return err
	}
	_, err := w.Write(b)
	return err
}

func (c *chain) read(r io.Reader, limit int64) ([]byte, error) {
	var header [36]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return nil, replication.ErrCorrupt
	}
	size := binary.BigEndian.Uint32(header[:])
	if int64(size) > limit {
		return nil, replication.ErrCorrupt
	}
	data := make([]byte, size)
	if _, err := io.ReadFull(r, data); err != nil {
		return nil, replication.ErrCorrupt
	}
	tag := mac(c.key, c.tag[:], data)
	if !hmac.Equal(header[4:], tag[:]) {
		return nil, replication.ErrAuthentication
	}
	c.tag = tag
	return data, nil
}

func encodeChunk(c replication.Chunk) []byte {
	b := make([]byte, 0, len(c.Key)+len(c.Value)+8)
	b = binary.BigEndian.AppendUint32(b, c.CRC32C)
	b = binary.BigEndian.AppendUint32(b, uint32(len(c.Key)))
	b = append(b, c.Key...)
	return append(b, c.Value...)
}

type snapshot struct {
	manifest replication.Manifest
	body     io.ReadCloser
	frames   chain
	limit    int64
}

func (s *snapshot) Close()                         { s.body.Close() }
func (s *snapshot) Manifest() replication.Manifest { return s.manifest }
func (s *snapshot) Chunks(ctx context.Context) iter.Seq2[replication.Chunk, error] {
	return func(yield func(replication.Chunk, error) bool) {
		for i := uint64(0); ; i++ {
			if err := ctx.Err(); err != nil {
				yield(replication.Chunk{}, err)
				return
			}
			b, err := s.frames.read(s.body, min(s.limit, replication.MaxFrame))
			if err != nil {
				yield(replication.Chunk{}, err)
				return
			}
			if i == s.manifest.Count {
				if len(b) != 0 {
					yield(replication.Chunk{}, replication.ErrCorrupt)
				}
				return
			}
			if len(b) < 8 || binary.BigEndian.Uint32(b[4:]) > uint32(len(b)-8) {
				yield(replication.Chunk{}, replication.ErrCorrupt)
				return
			}
			s.limit -= int64(len(b))
			end := 8 + int(binary.BigEndian.Uint32(b[4:]))
			chunk := replication.Chunk{Record: replication.Record{Key: b[8:end], Value: b[end:]}, CRC32C: binary.BigEndian.Uint32(b)}
			if !yield(chunk, nil) {
				return
			}
		}
	}
}
