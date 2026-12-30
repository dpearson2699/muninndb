package storage

import (
	"bytes"
	"context"

	"github.com/scrypster/muninndb/internal/v2/codec"
	"github.com/scrypster/muninndb/internal/v2/policy"
	"github.com/scrypster/muninndb/internal/v2/prefix"
)

type mergeProof struct {
	store          *Store
	cacheGen, seq  uint64
	verifiedAt     int64
	source, target codec.VaultRegistration
}

func (v *pinnedView) PrepareMergeRetirement(ctx context.Context, sourceName, targetName string) (*PreparedBatch, error) {
	if !v.admin() || v.scope.VaultID != [16]byte{} || v.grant.Incarnation() != [16]byte{} {
		return nil, policy.ErrPermissionDenied
	}
	if !isValidVaultName(sourceName) || !isValidVaultName(targetName) || sourceName == targetName {
		return nil, ErrInvalidRequest
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	source, found, err := v.GetVaultRegistration(sourceName)
	if err != nil {
		return nil, err
	}
	if !found || source.AuthOnly || source.Name != sourceName {
		return nil, ErrVaultNotFound
	}
	target, found, err := v.GetVaultRegistration(targetName)
	if err != nil {
		return nil, err
	}
	if !found || target.AuthOnly || target.Name != targetName || target.VaultID == source.VaultID {
		return nil, ErrConflict
	}
	memories := func(reg codec.VaultRegistration) *viewMemories {
		scope := prefix.Scope{DatasetID: v.root.physicalDataset, VaultID: reg.VaultID, IncarnationID: reg.IncarnationID}
		return &viewMemories{store: v.store, root: v.root, scope: scope, observe: true}
	}
	src, dst := memories(source), memories(target)
	now := v.store.clock.NowUnixNano()
	headers := prefix.VaultKindRange(prefix.VaultAuthoritative, src.scope, prefix.KindAuthHeaderV2)
	err = scanView(v, headers.Lower, headers.Upper, false, func(key, raw []byte) (bool, error) {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		h, err := codec.DecodeDomainRow(key, raw, codec.DecodeHeaderV2)
		if err != nil {
			return false, err
		}
		target, found, err := dst.GetHeader(h.ID)
		if err != nil {
			return false, err
		}
		if !found || target.ID != h.ID {
			return false, ErrConflict
		}
		want, live, err := mergeContent(src, h, now)
		if err != nil || !live {
			return false, err
		}
		got, live, err := mergeContent(dst, target, now)
		if err != nil {
			return false, err
		}
		if !live || got != want {
			return false, ErrConflict
		}
		return false, nil
	})
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	proof := mergeProof{store: v.store, cacheGen: v.root.cacheGen, seq: v.root.seq, verifiedAt: now, source: source, target: target}
	return PrepareBatch(newMutation(cmdAdmin, proof, len(sourceName)+len(targetName), retireMergedVault))
}

func mergeContent(reader *viewMemories, h *codec.HeaderV2, now int64) ([32]byte, bool, error) {
	if h.State.IsRetired() || h.IsExpired(now) {
		return [32]byte{}, false, nil
	}
	current, err := reader.isCurrentHead(h.ID)
	if err != nil || !current {
		return [32]byte{}, false, err
	}
	key, _, found, err := storedPublicContent(reader, h)
	if err != nil {
		return [32]byte{}, false, err
	}
	if !found {
		return [32]byte{}, false, ErrConflict
	}
	return NativeContentKey(h.Concept, key), true, nil
}

func retireMergedVault(w *cmdScratch, s prefix.Scope, now int64, proof mergeProof) (any, error) {
	if proof.store != w.writer || proof.cacheGen != w.writer.cacheGen || now < proof.verifiedAt ||
		s.VaultID != proof.source.VaultID || s.IncarnationID != proof.source.IncarnationID {
		return nil, ErrConflict
	}
	for _, reg := range []codec.VaultRegistration{proof.source, proof.target} {
		if w.vaultRevisions[reg.VaultID].mergeInputSeq > proof.seq {
			return nil, ErrConflict
		}
		current, found, err := scratchRow(w, prefix.GlobalVaultByNameKey(s.DatasetID, reg.Name), codec.DecodeVaultRegistration)
		if err != nil {
			return nil, err
		}
		if !found || current != reg {
			return nil, ErrConflict
		}
	}
	return retireVault(w, s, now, VaultRetirement{Name: proof.source.Name, Remove: true})
}

type vaultRevision struct {
	registrationSeq uint64
	mergeInputSeq   uint64
}

type vaultRevisions map[[16]byte]vaultRevision

func preservesMergeInputs(p Prepared) bool {
	switch cmd := p.(type) {
	case *PreparedTouchAccess, *PreparedLastAccessEntry, *PreparedUpdateTags,
		*PreparedAdjustConfidence, *PreparedFlagContradiction,
		*PreparedApplyEnrichment, *mutation[DigestUpdate], *PreparedPutVector,
		*PreparedUpdateAssocWeights, *PreparedDecayAssocWeights:
		return true
	case *PreparedUpdateMeta:
		return cmd.input.State == nil
	case *PreparedLink:
		return cmd.relType != codec.RelSupersedes
	case *PreparedBatch:
		for _, c := range cmd.commands {
			if !preservesMergeInputs(c) {
				return false
			}
		}
		return true
	}
	return false
}

func (m vaultRevisions) markMergeChange(vault [16]byte, seq uint64) {
	v := m[vault]
	v.mergeInputSeq = seq
	m[vault] = v
}

func (m vaultRevisions) record(ops []codec.ReplicationOp, seq uint64, incarnations map[[16]byte][16]byte) {
	for _, op := range ops {
		key := op.Key
		switch key[0] {
		case prefix.DatasetGlobal:
			if _, vault, err := prefix.ParseGlobalVaultNameByIDKey(key); err == nil {
				if _, exists := incarnations[vault]; exists {
					m[vault] = vaultRevision{registrationSeq: seq, mergeInputSeq: seq}
				} else {
					delete(m, vault)
				}
			}
		case prefix.VaultAuthoritative, prefix.VaultDerivedIndex:
			if op.Kind == codec.ReplOpDeleteRange {
				if len(key) < 1+prefix.ScopeLen || bytes.Compare(op.EndKey, prefix.PrefixUpperBound(key[:1+prefix.ScopeLen])) > 0 {
					for vault := range incarnations {
						m.markMergeChange(vault, seq)
					}
					continue
				}
			} else if !mergeInput(key) {
				continue
			}
			scope, err := prefix.DecodeScope(key[1:])
			if err == nil && incarnations[scope.VaultID] == scope.IncarnationID {
				m.markMergeChange(scope.VaultID, seq)
			}
		}
	}
}

func mergeInput(key []byte) bool {
	kind := key[prefix.VaultKindPrefixLen-1]
	if key[0] == prefix.VaultDerivedIndex {
		if kind != prefix.KindIdxAssocRevSorted {
			return false
		}
		_, _, _, rel, _, err := prefix.ParseAssocRevSortedKey(key)
		return err != nil || codec.RelType(rel) == codec.RelSupersedes
	}
	switch kind {
	case prefix.KindAuthHeaderV2, prefix.KindAuthBodyV2, prefix.KindAuthProvenance, prefix.KindAuthLineageMember, prefix.KindAuthLineageHead:
		return true
	}
	return false
}
