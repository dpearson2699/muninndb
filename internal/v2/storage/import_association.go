package storage

import (
	"strconv"
	"strings"

	"github.com/scrypster/muninndb/internal/v2/codec"
	"github.com/scrypster/muninndb/internal/v2/lineage"
	"github.com/scrypster/muninndb/internal/v2/policy"
	"github.com/scrypster/muninndb/internal/v2/prefix"
)

type importedAssociation struct {
	AssocRecord
	lineageID [16]byte
}

func PrepareImportAssociation(a AssocRecord, clock policy.Clock) (Prepared, error) {
	if a.SourceID == [16]byte{} || a.TargetID == [16]byte{} || !unitScore(a.Edge.Weight) || !unitScore(a.Edge.PeakWeight) || !unitScore(a.Edge.Confidence) {
		return nil, ErrInvalidRequest
	}
	in := importedAssociation{AssocRecord: a}
	if a.Edge.RelType == codec.RelSupersedes {
		if clock == nil {
			return nil, ErrInvalidRequest
		}
		in.lineageID = NewULIDAt(clock.NowUnixNano())
	}
	return newMutation(cmdDomain, in, 0, importAssociation), nil
}

func checkImportEndpoints(w *cmdScratch, s prefix.Scope, from, to [16]byte) error {
	for _, key := range [][16]byte{from, to} {
		if _, found, err := readHeaderScratch(w, s, key); err != nil {
			return err
		} else if !found {
			return ErrDanglingEndpoint
		}
	}
	return nil
}

func importAssociation(w *cmdScratch, s prefix.Scope, now int64, a importedAssociation) (any, error) {
	if err := checkImportEndpoints(w, s, a.SourceID, a.TargetID); err != nil {
		return nil, err
	}
	if a.Edge.RelType == codec.RelSupersedes {
		if err := importSupersession(w, s, now, a); err != nil {
			return nil, err
		}
	} else {
		k := AssociationKey{Src: a.SourceID, Dst: a.TargetID, RelType: a.Edge.RelType}
		if _, found, err := w.Get(prefix.AssocEdgeKey(s, k.Src, uint16(k.RelType), k.Dst)); err != nil || found {
			return nil, err
		}
		for _, key := range k.archiveKeys(s) {
			if _, found, err := w.Get(key); err != nil || found {
				return nil, err
			}
		}
	}
	return nil, writeAssocScratch(w, s, a.SourceID, a.TargetID, a.Edge)
}

func PrepareImportOrdinal(o codec.Ordinal) (Prepared, error) {
	p, err := PreparePutOrdinal(o)
	if err != nil {
		return nil, err
	}
	return newMutation(cmdDomain, p.input, p.input.size(), func(w *cmdScratch, s prefix.Scope, _ int64, row encodedRow[codec.Ordinal]) (any, error) {
		key := row.scopedKey(s)
		_, parent, child, err := prefix.ParsePairKey(key)
		if err != nil {
			return nil, err
		}
		if err := checkImportEndpoints(w, s, parent, child); err != nil {
			return nil, err
		}
		if _, found, err := w.Get(key); err != nil || found {
			return nil, err
		}
		w.Set(key, row.value)
		return nil, nil
	}), nil
}

const PendingLinkPrefix = "pending links "

const transferPrefix = "pending transfer "

type ImportProgress struct {
	Transfer string
	Links    string
}

func (p ImportProgress) Detail() string {
	if p.Transfer == "" {
		return p.Links
	}
	detail := transferPrefix + p.Transfer
	if p.Links != "" {
		detail += "\n" + p.Links
	}
	return detail
}

func importProgress(row codec.ProvenanceRecord) ImportProgress {
	var p ImportProgress
	if !isCopy(row.Event) {
		return p
	}
	detail := row.Detail
	if rest, found := strings.CutPrefix(detail, transferPrefix); found {
		p.Transfer, detail, _ = strings.Cut(rest, "\n")
	}
	if strings.HasPrefix(detail, PendingLinkPrefix) {
		p.Links = detail
	}
	return p
}

type importProgressChange struct {
	id             [16]byte
	transfer       string
	expected, next string
}

func PrepareCheckImportOrdinal(expected uint64) Prepared {
	return newMutation(cmdDomain, expected, 0, func(w *cmdScratch, s prefix.Scope, _ int64, expected uint64) (any, error) {
		stats, err := readVaultStatsScratch(w, s)
		if err != nil {
			return nil, err
		}
		if stats.NextOrdinal != expected {
			return nil, ErrConflict
		}
		return nil, nil
	})
}

func PrepareAdvanceImportLinks(id [16]byte, marker string, completed, next int, done bool) (Prepared, error) {
	if id == [16]byte{} || !strings.HasPrefix(marker, PendingLinkPrefix) || completed < 0 || next <= completed {
		return nil, ErrInvalidRequest
	}
	p := importProgressChange{id: id, expected: marker}
	if completed > 0 {
		p.expected += "/" + strconv.Itoa(completed)
	}
	if !done {
		p.next = marker + "/" + strconv.Itoa(next)
	}
	return newMutation(cmdDomain, p, len(p.expected)+len(p.next), advanceImport), nil
}

func PrepareFinishTransfer(id [16]byte, transfer string) (Prepared, error) {
	if id == [16]byte{} || transfer == "" {
		return nil, ErrInvalidRequest
	}
	p := importProgressChange{id: id, transfer: transfer}
	return newMutation(cmdDomain, p, len(transfer), advanceImport), nil
}

func (m *viewMemories) PendingImport(id [16]byte) (ImportProgress, error) {
	_, row, err := m.validity().origin(id)
	return importProgress(row), err
}

func advanceImport(w *cmdScratch, s prefix.Scope, _ int64, p importProgressChange) (any, error) {
	key, record, err := w.validity(s).origin(p.id)
	if err != nil {
		return nil, err
	}
	progress := importProgress(record)
	if p.transfer != "" {
		if progress.Transfer != p.transfer {
			return nil, ErrConflict
		}
		progress.Transfer = ""
	} else {
		if progress.Links != p.expected {
			return nil, ErrConflict
		}
		progress.Links = p.next
	}
	record.Detail = progress.Detail()
	raw, err := codec.EncodeProvenance(record)
	if err != nil {
		return nil, err
	}
	w.setGrouped(prefix.ProvenanceEngramPrefix(s, p.id), key, raw)
	return nil, nil
}

type historicalLineage struct{ *scratchLineageReader }

func (r historicalLineage) GetHeader(id [16]byte) (*codec.HeaderV2, bool, error) {
	h, found, err := r.scratchLineageReader.GetHeader(id)
	if err == nil && found && h.State.IsRetired() {
		h.State = codec.StateActive
	}
	return h, found, err
}

func importSupersession(w *cmdScratch, s prefix.Scope, now int64, a importedAssociation) error {
	reader := historicalLineage{&scratchLineageReader{scratch: w, scope: s}}
	plan, err := reader.declareWith(reader, nil, lineage.DeclareRequest{
		Kind: codec.SupersedeKindLink, SuccessorID: a.SourceID, PredecessorIDs: [][16]byte{a.TargetID}, NewLineageID: a.lineageID, DeclaredAtNs: a.Edge.CreatedAtNs,
	})
	if err != nil || plan.NoOp {
		return err
	}
	for i := range plan.HeaderPatches {
		plan.HeaderPatches[i].StampValidUntil = false
	}
	for i := range plan.PutPaths {
		row := &plan.PutPaths[i]
		h, ok, err := readHeaderScratch(w, s, row.MemberID)
		if err != nil {
			return err
		}
		if !ok {
			return ErrDanglingEndpoint
		}
		row.Path.State = h.State
		row.Path.HasValidUntil = h.HasValidUntil()
		row.Path.ValidUntilNs = h.ValidUntilNs
	}
	stats, err := readVaultStatsScratch(w, s)
	if err != nil {
		return err
	}
	return applyLineagePlanScratch(w, s, &stats, plan, now)
}
