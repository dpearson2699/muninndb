package storage

import (
	"bytes"
	"encoding/binary"
	"errors"
	"strings"

	"github.com/cockroachdb/pebble"
	"github.com/scrypster/muninndb/internal/v2/codec"
	"github.com/scrypster/muninndb/internal/v2/prefix"
)

func windowBound(ns int64, present bool) string {
	if !present {
		return ""
	}
	return string(binary.BigEndian.AppendUint64(nil, uint64(ns)))
}

func PublicContentKey(content string, from int64, hasFrom bool, until int64, hasUntil bool) [32]byte {
	return hashLengthDelimited("public-content", content, windowBound(from, hasFrom), windowBound(until, hasUntil))
}

func NativeContentKey(concept string, publicKey [32]byte) [32]byte {
	return hashLengthDelimited("native-content", concept, string(publicKey[:]))
}

func contentWindowHash(hash [32]byte, from int64, hasFrom bool, until int64, hasUntil bool) [32]byte {
	if !hasFrom && !hasUntil {
		return hash
	}
	return hashLengthDelimited(string(hash[:]), windowBound(from, hasFrom), windowBound(until, hasUntil))
}

type contentReader interface {
	GetHeader([16]byte) (*codec.HeaderV2, bool, error)
	getBodyWithRev([16]byte, uint64) (string, bool, error)
	validity() validityReader
	isCurrentHead([16]byte) (bool, error)
	ownerPointer([]byte) (codec.OwnerPointer, bool, error)
}

func (m *viewMemories) isCurrentHead(id [16]byte) (bool, error) {
	return IsCurrentHead((*pinnedView)(m), id)
}

func (m *viewMemories) ownerPointer(key []byte) (codec.OwnerPointer, bool, error) {
	return readRow((*pinnedView)(m), key, codec.DecodeOwnerPointer)
}

func (r *scratchLineageReader) ownerPointer(key []byte) (codec.OwnerPointer, bool, error) {
	return scratchRow(r.scratch, key, codec.DecodeOwnerPointer)
}

func (r *scratchLineageReader) validity() validityReader {
	return r.scratch.validity(r.scope)
}

func (r *scratchLineageReader) getBodyWithRev(id [16]byte, _ uint64) (string, bool, error) {
	body, ok, err := scratchRow(r.scratch, prefix.BodyV2Key(r.scope, id), codec.DecodeBodyV2)
	return string(body.Content), ok, err
}

func liveContentOwner(r contentReader, id [16]byte, nowNs int64) (*codec.HeaderV2, error) {
	h, found, err := r.GetHeader(id)
	if err != nil || !found || !EligibleContentOwner(h, nowNs) {
		return nil, err
	}
	current, err := r.isCurrentHead(id)
	if err != nil || !current {
		return nil, err
	}
	return h, nil
}

func matchesPublicContent(r contentReader, id [16]byte, key [32]byte, nowNs int64) (bool, error) {
	h, err := liveContentOwner(r, id, nowNs)
	if err != nil || h == nil {
		return false, err
	}
	stored, _, found, err := storedPublicContent(r, h)
	return found && stored == key, err
}

func storedPublicContent(r contentReader, h *codec.HeaderV2) ([32]byte, string, bool, error) {
	body, found, err := r.getBodyWithRev(h.ID, h.BodyRev)
	if err != nil || !found {
		return [32]byte{}, "", false, err
	}
	hasFrom, err := r.validity().explicitStart(h, body)
	if err != nil {
		return [32]byte{}, "", false, err
	}
	return PublicContentKey(body, h.ValidFromNs, hasFrom, h.ValidUntilNs, h.HasValidUntil()), body, true, nil
}

func (r *scratchLineageReader) preserveStoredContent(id, lineageID [16]byte, nowNs int64) error {
	h, found, err := r.GetHeader(id)
	if err != nil || !found || !EligibleContentOwner(h, nowNs) {
		return err
	}
	h.LineageID = lineageID
	key, body, found, err := storedPublicContent(r, h)
	if err != nil || !found {
		return err
	}
	window, err := ownerWindow(r, h)
	if err != nil {
		return err
	}
	slot, err := resolveContentOwner(r, h.OwnerHash, window, nowNs)
	if err != nil {
		return err
	}
	return r.preserveContent(&slot, key, body, h.OwnerHash, [16]byte{}, nowNs)
}

func publicContentOwner(r contentReader, key [32]byte, nowNs int64) ([16]byte, error) {
	ptr, found, err := r.ownerPointer(prefix.ContentOwnerKey(r.validity().scope, key))
	if err != nil || !found {
		return [16]byte{}, err
	}
	valid, err := matchesPublicContent(r, ptr.OwnerID, key, nowNs)
	if err != nil || !valid {
		return [16]byte{}, err
	}
	return ptr.OwnerID, nil
}

func (m *viewMemories) PublicContentOwner(key [32]byte, nowNs int64) ([16]byte, error) {
	return publicContentOwner(m, key, nowNs)
}

func (r *scratchLineageReader) claimPublic(key [32]byte, id, hint [16]byte, nowNs int64) error {
	owner, err := publicContentOwner(r, key, nowNs)
	if err != nil || owner != [16]byte{} {
		return err
	}
	if hint != [16]byte{} && hint != id {
		valid, err := matchesPublicContent(r, hint, key, nowNs)
		if err != nil || !valid {
			return err
		}
		id = hint
	}
	return writeContentOwnerScratch(r.scratch, prefix.ContentOwnerKey(r.scope, key), id)
}

func nativeContentOwner(r contentReader, hash [32]byte, key []byte, nowNs int64) (*codec.HeaderV2, error) {
	ptr, found, err := r.ownerPointer(key)
	if err != nil || !found {
		return nil, err
	}
	h, err := liveContentOwner(r, ptr.OwnerID, nowNs)
	if err != nil || h == nil || h.OwnerHash != hash {
		return nil, err
	}
	return h, nil
}

func ownerWindow(r contentReader, h *codec.HeaderV2) ([32]byte, error) {
	validity := r.validity()
	var content string
	if validity.imported != nil && h.HasValidFrom() && h.ValidFromNs == h.CreatedAtNs {
		var err error
		content, _, err = r.getBodyWithRev(h.ID, h.BodyRev)
		if err != nil {
			return [32]byte{}, err
		}
	}
	hasFrom, err := validity.explicitStart(h, content)
	if err != nil {
		return [32]byte{}, err
	}
	return contentWindowHash(h.OwnerHash, h.ValidFromNs, hasFrom, h.ValidUntilNs, h.HasValidUntil()), nil
}

func (m *viewMemories) ContentWindowOwner(h *codec.HeaderV2, from int64, hasFrom bool, nowNs int64) ([16]byte, error) {
	return contentWindowOwner(m, h, from, hasFrom, nowNs)
}

func contentWindowOwner(r contentReader, h *codec.HeaderV2, from int64, hasFrom bool, nowNs int64) ([16]byte, error) {
	window := contentWindowHash(h.OwnerHash, from, hasFrom, h.ValidUntilNs, h.HasValidUntil())
	slot, err := resolveContentOwner(r, h.OwnerHash, window, nowNs)
	if err != nil || slot.match == nil {
		return [16]byte{}, err
	}
	return slot.match.ID, nil
}

type contentOwnerSlot struct {
	key, movePrimaryTo []byte
	primary, match     *codec.HeaderV2
}

func resolveContentOwner(r contentReader, hash, window [32]byte, nowNs int64) (contentOwnerSlot, error) {
	scope := r.validity().scope
	key := prefix.ContentOwnerKey(scope, hash)
	primary, err := nativeContentOwner(r, hash, key, nowNs)
	slot := contentOwnerSlot{key: key, primary: primary}
	if err != nil {
		return slot, err
	}
	if primary != nil {
		current, err := ownerWindow(r, primary)
		if err != nil {
			return slot, err
		}
		if current == window {
			slot.match = primary
			return slot, nil
		}
		if window == hash {
			slot.movePrimaryTo = prefix.ContentOwnerKey(scope, current)
			return slot, nil
		}
	}
	if window != hash {
		qualified := prefix.ContentOwnerKey(scope, window)
		slot.match, err = nativeContentOwner(r, hash, qualified, nowNs)
		if err == nil && slot.match != nil {
			current, windowErr := ownerWindow(r, slot.match)
			if windowErr != nil {
				return slot, windowErr
			}
			if current != window {
				slot.match = nil
			}
		}
		if primary != nil || slot.match != nil {
			slot.key = qualified
		}
	}
	return slot, err
}

func (slot contentOwnerSlot) claim(w *cmdScratch, id [16]byte) error {
	if slot.movePrimaryTo != nil {
		if err := writeContentOwnerScratch(w, slot.movePrimaryTo, slot.primary.ID); err != nil {
			return err
		}
	}
	return writeContentOwnerScratch(w, slot.key, id)
}

func writeContentOwnerScratch(w *cmdScratch, key []byte, id [16]byte) error {
	raw, err := codec.EncodeOwnerPointer(codec.OwnerPointer{OwnerID: id})
	if err != nil {
		return err
	}
	w.Set(key, raw)
	return nil
}

type importedContentOwner struct {
	key   [32]byte
	owner [16]byte
}

func PrepareImportContentOwner(key [32]byte, owner [16]byte) (Prepared, error) {
	if owner == [16]byte{} {
		return nil, ErrInvalidRequest
	}
	return newMutation(cmdDomain, importedContentOwner{key, owner}, 0, func(w *cmdScratch, s prefix.Scope, now int64, claim importedContentOwner) (any, error) {
		reader := scratchLineageReader{scratch: w, scope: s}
		return nil, reader.claimStoredContent(claim.owner, &claim.key, now)
	}), nil
}

func (r *scratchLineageReader) claimStoredContent(id [16]byte, key *[32]byte, nowNs int64) error {
	h, err := liveContentOwner(r, id, nowNs)
	if err != nil || h == nil {
		return err
	}
	public, body, found, err := storedPublicContent(r, h)
	if err != nil || !found {
		return err
	}
	if key == nil || *key == public {
		if err := r.claimPublic(public, id, [16]byte{}, nowNs); err != nil {
			return err
		}
	}
	if key != nil && (*key != NativeContentKey(h.Concept, public) || h.OwnerHash != NativeContentHash(h.Concept, body)) {
		return nil
	}
	window, err := ownerWindow(r, h)
	if err != nil {
		return err
	}
	slot, err := resolveContentOwner(r, h.OwnerHash, window, nowNs)
	if err != nil || slot.match != nil {
		return err
	}
	return slot.claim(r.scratch, id)
}

func changeContentOwner(w *cmdScratch, scope prefix.Scope, previous, next *codec.HeaderV2, nowNs int64, editedBody *string) error {
	if previous.Ownership != codec.OwnershipContent {
		return nil
	}
	reader := scratchLineageReader{scratch: w, scope: scope}
	body, found, err := reader.getBodyWithRev(previous.ID, previous.BodyRev)
	if err != nil {
		return err
	}
	hasFrom, err := reader.validity().explicitStart(previous, body)
	if err != nil {
		return err
	}
	eligible := next != nil && EligibleContentOwner(next, nowNs)
	nextBody := body
	if editedBody != nil {
		nextBody = *editedBody
	}
	var nextKey [32]byte
	if eligible || editedBody != nil {
		nextKey = PublicContentKey(nextBody, next.ValidFromNs, hasFrom, next.ValidUntilNs, eligible && next.HasValidUntil())
	}
	window := contentWindowHash(previous.OwnerHash, previous.ValidFromNs, hasFrom, previous.ValidUntilNs, previous.HasValidUntil())
	keys := make([][32]byte, 1, 3)
	keys[0] = previous.OwnerHash
	if window != previous.OwnerHash {
		keys = append(keys, window)
	}
	keepPublic := false
	if found {
		previousKey := PublicContentKey(body, previous.ValidFromNs, hasFrom, previous.ValidUntilNs, previous.HasValidUntil())
		keepPublic = eligible && EligibleContentOwner(previous, nowNs) && nextKey == previousKey
		if !keepPublic {
			keys = append(keys, previousKey)
		} else if previous.OwnerHash == next.OwnerHash {
			return nil
		}
	}
	release := func() error {
		for _, key := range keys {
			if err := deleteOwnerIfMatchesScratch(w, prefix.ContentOwnerKey(scope, key), previous.ID); err != nil {
				return err
			}
		}
		return nil
	}
	var except [16]byte
	if !keepPublic {
		if err := release(); err != nil {
			return err
		}
		except = previous.ID
	}
	if next == nil || !eligible && editedBody == nil {
		return nil
	}
	window = contentWindowHash(next.OwnerHash, next.ValidFromNs, hasFrom, next.ValidUntilNs, eligible && next.HasValidUntil())
	slot, err := resolveContentOwner(&reader, next.OwnerHash, window, nowNs)
	if err != nil {
		return err
	}
	if found || editedBody != nil {
		if err := reader.preserveContent(&slot, nextKey, nextBody, next.OwnerHash, except, nowNs); err != nil {
			return err
		}
	}
	if editedBody != nil && slot.match != nil {
		return ErrConflict
	}
	if keepPublic {
		if err := release(); err != nil {
			return err
		}
	}
	if !eligible || slot.match != nil {
		return nil
	}
	current, err := reader.isCurrentHead(next.ID)
	if err != nil || !current {
		return err
	}
	if err := slot.claim(w, next.ID); err != nil {
		return err
	}
	if !found && editedBody == nil {
		return nil
	}
	return reader.claimPublic(nextKey, next.ID, [16]byte{}, nowNs)
}

type contentMatches struct {
	public [16]byte
	native *codec.HeaderV2
}

func (r *scratchLineageReader) preserveContent(slot *contentOwnerSlot, key [32]byte, content string, hash [32]byte, except [16]byte, nowNs int64) error {
	owner, err := publicContentOwner(r, key, nowNs)
	if err != nil || owner != [16]byte{} && slot.match != nil {
		return err
	}
	var nativeHash *[32]byte
	if slot.match == nil {
		nativeHash = &hash
	}
	matches, err := r.unindexedContent(key, content, except, nativeHash, nowNs)
	if err != nil {
		return err
	}
	if owner == [16]byte{} && matches.public != [16]byte{} {
		if err := writeContentOwnerScratch(r.scratch, prefix.ContentOwnerKey(r.scope, key), matches.public); err != nil {
			return err
		}
	}
	if matches.native != nil {
		slot.match = matches.native
		return slot.claim(r.scratch, matches.native.ID)
	}
	return nil
}

func (r *scratchLineageReader) unindexedContent(key [32]byte, content string, except [16]byte, nativeHash *[32]byte, nowNs int64) (contentMatches, error) {
	var matches contentMatches
	var fallback [16]byte
	visit := func(k, raw []byte) error {
		_, id, err := prefix.ParseBodyV2Key(k)
		if err != nil || id == except {
			return err
		}
		wantPublic := bytes.Compare(id[:], matches.public[:]) > 0
		wantNative := nativeHash != nil && (matches.native == nil || bytes.Compare(id[:], matches.native.ID[:]) > 0)
		if !wantPublic && !wantNative {
			return nil
		}
		body, err := codec.DecodeBodyV2(raw)
		if err != nil || string(body.Content) != content {
			return err
		}
		h, err := liveContentOwner(r, id, nowNs)
		if err != nil || h == nil {
			return err
		}
		hasFrom, err := r.validity().explicitStart(h, content)
		if err != nil || PublicContentKey(content, h.ValidFromNs, hasFrom, h.ValidUntilNs, h.HasValidUntil()) != key {
			return err
		}
		owner, err := contentWindowOwner(r, h, h.ValidFromNs, hasFrom, nowNs)
		if err != nil {
			return err
		}
		if owner == id || owner == [16]byte{} {
			if wantPublic {
				matches.public = id
			}
			if wantNative && h.OwnerHash == *nativeHash {
				matches.native = h
			}
		} else if bytes.Compare(id[:], fallback[:]) > 0 {
			fallback = id
		}
		return nil
	}
	w := r.scratch
	bounds := prefix.VaultKindRange(prefix.VaultAuthoritative, r.scope, prefix.KindAuthBodyV2)
	it, err := w.base.NewIter(&pebble.IterOptions{LowerBound: bounds.Lower, UpperBound: bounds.Upper})
	if err != nil {
		return contentMatches{}, err
	}
	for ok := it.Last(); ok; ok = it.Prev() {
		k := it.Key()
		if _, ok := w.sets[string(k)]; ok {
			continue
		}
		if _, deleted := w.deletes[string(k)]; deleted || w.inDeletedRange(k) {
			continue
		}
		if err := visit(k, it.Value()); err != nil {
			return contentMatches{}, errors.Join(err, it.Close())
		}
		if matches.public != [16]byte{} && (nativeHash == nil || matches.native != nil) {
			break
		}
	}
	if err := errors.Join(it.Error(), it.Close()); err != nil {
		return contentMatches{}, err
	}
	for k, raw := range w.sets {
		if strings.HasPrefix(k, string(bounds.Lower)) {
			if err := visit([]byte(k), raw); err != nil {
				return contentMatches{}, err
			}
		}
	}
	if matches.public == [16]byte{} {
		matches.public = fallback
	}
	return matches, nil
}
