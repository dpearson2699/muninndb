package storage

import (
	"crypto/sha256"
	"slices"
	"strings"
	"unsafe"

	"github.com/scrypster/muninndb/internal/v2/codec"
	"github.com/scrypster/muninndb/internal/v2/policy"
	"github.com/scrypster/muninndb/internal/v2/prefix"
)

type PreparedDeleteOrdinal = mutation[codec.Ordinal]

func PrepareDeleteOrdinal(parent, child [16]byte) (*PreparedDeleteOrdinal, error) {
	if parent == [16]byte{} || child == [16]byte{} {
		return nil, ErrInvalidRequest
	}
	return newMutation(cmdDomain, codec.Ordinal{ParentID: parent, ChildID: child}, 0, func(w *cmdScratch, s prefix.Scope, _ int64, o codec.Ordinal) (any, error) {
		w.Delete(prefix.OrdinalKey(s, o.ParentID, o.ChildID))
		return nil, nil
	}), nil
}

type validUntilStamp struct {
	id         [16]byte
	until      *int64
	onlyIfOpen bool
}

type PreparedStampValidUntil = mutation[validUntilStamp]

func PrepareStampValidUntil(id [16]byte, untilNs *int64, onlyIfOpen bool) (*PreparedStampValidUntil, error) {
	if id == [16]byte{} {
		return nil, ErrInvalidRequest
	}
	return newMutation(cmdDomain, validUntilStamp{id, copyOptional(untilNs), onlyIfOpen}, 8, func(w *cmdScratch, s prefix.Scope, now int64, u validUntilStamp) (any, error) {
		h, ok, err := readHeaderScratch(w, s, u.id)
		if err != nil {
			return nil, err
		}
		if !ok {
			return nil, ErrNotFound
		}
		eligible := eligibleForFTS(h)
		previous := *h
		if u.until == nil {
			if u.onlyIfOpen || !h.HasValidUntil() {
				return false, nil
			}
			h.ClearValidUntil()
		} else {
			if h.HasValidUntil() && (u.onlyIfOpen || h.ValidUntilNs == *u.until) {
				return false, nil
			}
			h.SetValidUntil(*u.until)
		}
		h.RecordRev++
		if err := reconcileFTSScratch(w, s, h, eligible); err != nil {
			return nil, err
		}
		if err := syncLineagePathHeaderScratch(w, s, h); err != nil {
			return nil, err
		}
		if err := writeHeaderScratch(w, s, h); err != nil {
			return nil, err
		}
		if err := releaseContentOwnerScratch(w, s, &previous); err != nil {
			return nil, err
		}
		if err := claimContentOwnerScratch(w, s, h, now, claimOnRestore); err != nil {
			return nil, err
		}
		return true, appendProvenance(w, s, u.id, codec.ProvenanceRecord{Event: "stamp-valid-until", RecordedAtNs: now, LineageID: h.LineageID})
	}), nil
}

type PreparedPutIdempotencyReceipt = mutation[encodedRow[codec.IdempotencyReceipt]]

func PreparePutIdempotencyReceipt(op string, rec codec.IdempotencyReceipt) (*PreparedPutIdempotencyReceipt, error) {
	if op == "" || rec.EngramID == [16]byte{} {
		return nil, ErrInvalidRequest
	}
	return putRow(cmdDomain, prefix.IdempotencyReceiptKey(prefix.Scope{}, sha256.Sum256([]byte(op))), rec, codec.EncodeIdempotencyReceipt)
}

func (p *pinnedView) LookupReceipt(op string) (codec.IdempotencyReceipt, bool, error) {
	return readSpaceRow(p, prefix.IdempotencyReceiptKey(p.scope, sha256.Sum256([]byte(op))), func(_, raw []byte) (codec.IdempotencyReceipt, error) { return codec.DecodeIdempotencyReceipt(raw) })
}

func (p *pinnedView) LookupUpsertKey(hash [32]byte) ([16]byte, error) {
	owner, _, err := readSpaceRow(p, prefix.UpsertOwnerKey(p.scope, hash), func(_, raw []byte) (codec.OwnerPointer, error) { return codec.DecodeOwnerPointer(raw) })
	return owner.OwnerID, err
}

type upsertAction uint8

const (
	repointUpsert upsertAction = iota
	claimFreeUpsert
	recordFormerUpsert
)

type upsertOwner struct {
	id     [16]byte
	hash   [32]byte
	action upsertAction
}

type PreparedRepointUpsertKey = mutation[upsertOwner]

func PrepareRepointUpsertKey(hash [32]byte, id [16]byte) (*PreparedRepointUpsertKey, error) {
	return prepareUpsertOwner(upsertOwner{id, hash, repointUpsert})
}

func PrepareImportUpsertKey(hash [32]byte, id [16]byte, current bool) (Prepared, error) {
	action := recordFormerUpsert
	if current {
		action = claimFreeUpsert
	}
	return prepareUpsertOwner(upsertOwner{id, hash, action})
}

func prepareUpsertOwner(owner upsertOwner) (*PreparedRepointUpsertKey, error) {
	if owner.id == [16]byte{} {
		return nil, ErrInvalidRequest
	}
	return newMutation(cmdDomain, owner, 0, func(w *cmdScratch, s prefix.Scope, _ int64, u upsertOwner) (any, error) {
		h, ok, err := readHeaderScratch(w, s, u.id)
		if err != nil {
			return nil, err
		}
		if !ok {
			return nil, ErrNotFound
		}
		if h.HasOwnerHash && (u.action != repointUpsert || h.Ownership != codec.OwnershipUpsert || h.OwnerHash != u.hash) {
			return nil, ErrConflict
		}
		key := prefix.UpsertOwnerKey(s, u.hash)
		assign := u.action == repointUpsert
		if u.action == claimFreeUpsert {
			_, found, err := scratchRow(w, key, codec.DecodeOwnerPointer)
			if err != nil {
				return nil, err
			}
			assign = !found
		}
		h.Ownership = codec.OwnershipFormer
		if assign {
			raw, err := codec.EncodeOwnerPointer(codec.OwnerPointer{OwnerID: u.id})
			if err != nil {
				return nil, err
			}
			w.Set(key, raw)
			h.Ownership = codec.OwnershipUpsert
		}
		h.HasOwnerHash = true
		h.OwnerHash = u.hash
		h.RecordRev++
		return nil, writeHeaderScratch(w, s, h)
	}), nil
}

type accessEntry struct {
	id     [16]byte
	at     int64
	remove bool
}

type PreparedLastAccessEntry = mutation[accessEntry]

func PrepareLastAccessEntry(id [16]byte, atNs int64, remove bool) (*PreparedLastAccessEntry, error) {
	if id == [16]byte{} {
		return nil, ErrInvalidRequest
	}
	return newMutation(cmdDomain, accessEntry{id, atNs, remove}, 0, func(w *cmdScratch, s prefix.Scope, _ int64, u accessEntry) (any, error) {
		h, ok, err := readHeaderScratch(w, s, u.id)
		if err != nil {
			return nil, err
		}
		if !ok {
			if u.remove {
				return nil, nil
			}
			return nil, ErrNotFound
		}
		if h.HasLastAccess() {
			if u.remove && h.LastAccessNs/1e6 != u.at/1e6 {
				return nil, nil
			}
			w.Delete(prefix.LastAccessIdxKey(s, h.LastAccessNs, h.ID))
		}
		if u.remove {
			h.TimePresenceMask &^= codec.TimeMaskLastAccess
			h.LastAccessNs = 0
		} else {
			h.SetLastAccess(u.at)
			w.Set(prefix.LastAccessIdxKey(s, u.at, h.ID), codec.EncodeMarker())
		}
		h.RecordRev++
		return nil, writeHeaderScratch(w, s, h)
	}), nil
}

type provenanceEntry struct {
	id  [16]byte
	row codec.ProvenanceRecord
}

type PreparedAppendProvenance = mutation[provenanceEntry]

func PrepareAppendProvenance(id [16]byte, row codec.ProvenanceRecord) (*PreparedAppendProvenance, error) {
	if id == [16]byte{} || row.Event == "" {
		return nil, ErrInvalidRequest
	}
	row.Event = strings.Clone(row.Event)
	row.Actor = strings.Clone(row.Actor)
	row.Detail = strings.Clone(row.Detail)
	return newMutation(cmdDomain, provenanceEntry{id, row}, len(row.Event)+len(row.Actor)+len(row.Detail), func(w *cmdScratch, s prefix.Scope, now int64, p provenanceEntry) (any, error) {
		h, ok, err := readHeaderScratch(w, s, p.id)
		if err != nil {
			return nil, err
		}
		if !ok {
			return nil, ErrNotFound
		}
		p.row.RecordedAtNs = now
		p.row.LineageID = h.LineageID
		return nil, appendProvenance(w, s, p.id, p.row)
	}), nil
}

func appendProvenance(w *cmdScratch, s prefix.Scope, id [16]byte, row codec.ProvenanceRecord) error {
	raw, err := codec.EncodeProvenance(row)
	if err != nil {
		return err
	}
	for seq := uint64(0); ; seq++ {
		key := prefix.ProvenanceKey(s, id, row.RecordedAtNs, seq)
		_, ok, err := w.Get(key)
		if err != nil {
			return err
		}
		if !ok {
			w.Set(key, raw)
			return nil
		}
	}
}

type PreparedFlagContradiction = mutation[codec.Contradiction]

func PrepareFlagContradiction(a, b [16]byte) (*PreparedFlagContradiction, error) {
	a, b = orderedPair(a, b)
	if a == b || a == [16]byte{} {
		return nil, ErrInvalidRequest
	}
	return newMutation(cmdDomain, codec.Contradiction{A: a, B: b, RelType: codec.RelContradicts}, 0, func(w *cmdScratch, s prefix.Scope, now int64, c codec.Contradiction) (any, error) {
		k := prefix.ContradictionKey(s, c.A, c.B)
		if _, found, err := w.Get(k); found || err != nil {
			return false, err
		}
		c.DetectedAtNs = now
		raw, err := codec.EncodeContradiction(c)
		if err != nil {
			return nil, err
		}
		w.Set(k, raw)
		return true, nil
	}), nil
}

type RecordMetadata struct {
	Superseded                bool
	ExpectedUpsertOwner       [16]byte
	Stages                    []codec.DigestState
	State                     codec.LifecycleState
	UpdatedAtNs, LastAccessNs int64
	AccessCount               uint32
	Relevance                 float32
	Provenance                codec.ProvenanceRecord
}

func PrepareRecord(in RememberInput, meta RecordMetadata, clock policy.Clock) (*PreparedRemember, error) {
	if meta.Provenance.Event == "" || (in.UpsertKey != "" && meta.Provenance.Event != "create") {
		return nil, ErrInvalidRequest
	}
	p, err := PrepareRemember(in, clock)
	if err != nil {
		return nil, err
	}
	if _, err := PrepareUpdateMeta(MetaUpdate{ID: p.id, State: &meta.State, Relevance: &meta.Relevance}); err != nil {
		return nil, err
	}
	row := &meta.Provenance
	row.Event = strings.Clone(row.Event)
	row.Actor = strings.Clone(row.Actor)
	row.Detail = strings.Clone(row.Detail)
	meta.Stages = slices.Clone(meta.Stages)
	for _, stage := range meta.Stages {
		if stage.Status != codec.DigestStatusApplied || stage.Stage == 0 {
			return nil, ErrInvalidRequest
		}
	}
	p.estBytes = addSaturatingBytes(p.estBytes, int64(len(meta.Stages))*int64(unsafe.Sizeof(codec.DigestState{})))
	p.initial = &meta
	p.estBytes = addSaturatingBytes(p.estBytes, int64(unsafe.Sizeof(meta))+int64(len(row.Event)+len(row.Actor)+len(row.Detail)))
	return p, nil
}

func (p *pinnedView) GetRecallEvent(key [16]byte) (codec.RecallEvent, bool, error) {
	return readRow(p, prefix.RecallEventKey(p.scope, key), codec.DecodeRecallEvent)
}

func PrepareEditInput(id [16]byte, rev uint64, concept, content string) (*PreparedRemember, error) {
	if rev == 0 || id == [16]byte{} {
		return nil, ErrInvalidRequest
	}
	cmd, err := PrepareRemember(RememberInput{ID: id, Concept: concept, Content: content}, nil)
	if err != nil {
		return nil, err
	}
	cmd.editRev = rev
	return cmd, nil
}

func (s *Store) editInput(w *cmdScratch, scope prefix.Scope, cmd *PreparedRemember, now int64) (RememberResult, error) {
	var result RememberResult
	h, ok, err := readHeaderScratch(w, scope, cmd.id)
	if err != nil {
		return result, err
	}
	if !ok {
		return result, ErrNotFound
	}
	if h.InputRev != cmd.editRev || h.State.IsRetired() {
		return result, ErrConflict
	}
	if h.Ownership == codec.OwnershipContent {
		omitted, err := w.validity(scope).importedOmittedStart(h, "")
		if err != nil {
			return result, err
		}
		if omitted {
			h.TimePresenceMask &^= codec.TimeMaskValidFrom
			h.ValidFromNs = 0
		}
		if err := releaseContentOwnerScratch(w, scope, h); err != nil {
			return result, err
		}
		h.OwnerHash = cmd.contentHash
		if err := claimContentOwnerScratch(w, scope, h, now, claimOnEdit); err != nil {
			return result, err
		}
	}
	if err := retireWorkJobsForEngramScratch(w, scope, h.ID, now, false); err != nil {
		return result, err
	}
	if err := removeVectorsForHardDeleteScratch(w, scope, h.ID, s.nextVectorSeq); err != nil {
		return result, err
	}
	h.Concept = cmd.concept
	h.BodyRev++
	h.InputRev++
	h.RecordRev++
	h.SetUpdatedAt(now)
	w.Set(prefix.BodyV2Key(scope, h.ID), cmd.encodedBody)
	if err := writeHeaderScratch(w, scope, h); err != nil {
		return result, err
	}
	if err := rebuildFTSScratch(w, scope, h); err != nil {
		return result, err
	}
	for bit := uint8(1); bit != 0; bit <<= 1 {
		key := prefix.DigestStateKey(scope, h.ID, bit, [32]byte{})
		row, ok, err := scratchRow(w, key, codec.DecodeDigestState)
		if err != nil {
			return result, err
		}
		if !ok || row.InputRev != cmd.editRev || row.Status != codec.DigestStatusApplied || bit == DigestEmbed {
			continue
		}
		row.InputRev = h.InputRev
		raw, err := codec.EncodeDigestState(row)
		if err != nil {
			return result, err
		}
		w.Set(key, raw)
	}
	return RememberResult{ID: h.ID, BodyRev: h.BodyRev, RecordRev: h.RecordRev, LineageID: h.LineageID}, nil
}
