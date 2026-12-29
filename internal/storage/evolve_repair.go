package storage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/cockroachdb/pebble"
	"github.com/scrypster/muninndb/internal/storage/erf"
	"github.com/scrypster/muninndb/internal/storage/keys"
)

type VaultRepairGuard struct {
	Owner       string
	Incarnation string
}

func (ps *PebbleStore) VaultRepairGuard(ws [8]byte) (VaultRepairGuard, error) {
	ownerBytes, err := Get(ps.db, keys.VaultMetaKey(ws))
	if err != nil {
		return VaultRepairGuard{}, fmt.Errorf("vault repair guard: meta: %w", err)
	}
	incBytes, err := Get(ps.db, keys.VaultIncarnationKey(ws))
	if err != nil {
		return VaultRepairGuard{}, fmt.Errorf("vault repair guard: incarnation: %w", err)
	}
	return VaultRepairGuard{
		Owner:       string(ownerBytes),
		Incarnation: string(incBytes),
	}, nil
}

func (ps *PebbleStore) commitRepairBatch(batch *pebble.Batch, opts *pebble.WriteOptions) error {
	commit := func() error {
		return ps.commitBatch(batch, opts)
	}
	if ps.repLogCommit != nil {
		return ps.repLogCommit(batch, commit)
	}
	if err := commit(); err != nil {
		return err
	}
	ps.replicateBatch(batch)
	return nil
}

// GetEvolveRepairMark reads the per-vault evolve entity-link repair watermark
// (0x2B). Returns 0 if the vault has never completed a clean repair pass.
func (ps *PebbleStore) GetEvolveRepairMark(ctx context.Context, ws [8]byte) (uint8, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	val, closer, err := ps.db.Get(keys.EvolveRepairMarkKey(ws))
	if err != nil {
		if errors.Is(err, pebble.ErrNotFound) {
			return 0, nil
		}
		return 0, fmt.Errorf("get evolve repair mark: %w", err)
	}
	defer closer.Close()
	if len(val) == 0 {
		return 0, nil
	}
	return val[0], nil
}

// SetEvolveRepairMark records that a repair pass at the given version
// completed cleanly over the vault, so later boots can skip the full
// soft-deleted scan.
func (ps *PebbleStore) SetEvolveRepairMark(ctx context.Context, ws [8]byte, version uint8) error {
	ps.applierMu.Lock()
	defer ps.applierMu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	batch := ps.db.NewBatch()
	defer batch.Close()
	if err := batch.Set(keys.EvolveRepairMarkKey(ws), []byte{version}, nil); err != nil {
		return err
	}
	return ps.commitRepairBatch(batch, pebble.NoSync)
}

func (ps *PebbleStore) SetEvolveRepairMarkIfUnchanged(ctx context.Context, ws [8]byte, version uint8, expected VaultRepairGuard) (bool, error) {
	ps.applierMu.Lock()
	defer ps.applierMu.Unlock()
	if err := ctx.Err(); err != nil {
		return false, err
	}
	cur, err := ps.VaultRepairGuard(ws)
	if err != nil {
		return false, err
	}
	if cur != expected {
		return false, nil
	}
	batch := ps.db.NewBatch()
	defer batch.Close()
	if err := batch.Set(keys.EvolveRepairMarkKey(ws), []byte{version}, nil); err != nil {
		return false, err
	}
	if err := ps.commitRepairBatch(batch, pebble.NoSync); err != nil {
		return false, err
	}
	return true, nil
}

// DeleteEvolveRepairMark removes the 0x2B watermark for ws, so the next boot's
// startup pass re-scans the vault instead of trusting a prior clean pass.
//
// #761: this is the operator escape hatch for the rollback residual both
// repair watermarks document — a pre-fix binary run after the mark is written
// can accrue new damage the mark then masks, and the only recovery on record
// was bumping the repair-version constant (a recompile) or `ClearVault`
// (which drops the vault's data too). Deleting the mark is neither: both
// repairs are idempotent by design (re-running one that already succeeded is
// a no-op scan), so this is safe to call on a vault that does not need it.
// Deleting a key that is already absent is itself a no-op (Pebble Delete on a
// missing key does not error).
func (ps *PebbleStore) DeleteEvolveRepairMark(ctx context.Context, ws [8]byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return ps.db.Delete(keys.EvolveRepairMarkKey(ws), pebble.NoSync)
}

// RepairEvolveEntityCarry atomically writes the full carried entity set for a
// supersede-successor stripped by the pre-fix Evolve path (#622): all 0x20/0x23
// link keys, all 0x21/0x26 relationship keys, and the digest flag, in ONE
// Pebble batch. A successor is repaired completely or not at all — a kill
// mid-repair can never strand a partial link set that the "has any link"
// skip test would then treat as intact forever.
//
// The per-engram stripe lock (casLocks.For(succID)) is held across the
// existence re-check and the batch commit. Writers that respect casLocks
// (DeleteEngram, CompareAndSet) cannot interleave, and applierMu serializes
// the final authoritative re-check and commit against incoming replication
// batches. When cluster replication is configured, commits route through
// repLogCommit / replicateBatch so the leader's repair replicates in causal
// order and followers refuse out-of-band repair writes.
//
// Post-commit, the mention-count and co-occurrence ledgers are funded for the
// carried links, mirroring Evolve's carry (and DeleteEngram's post-commit
// decrements): a crash between commit and funding leaves counts slightly low
// with the links intact.
//
// Returns false if the successor no longer exists, the vault changed, or the
// successor already has links (all re-checked under lock) — nothing was written.
func (ps *PebbleStore) RepairEvolveEntityCarry(ctx context.Context, ws [8]byte, succID ULID, entityNames []string, rels []RelationshipRecord, digestFlag uint16) (bool, error) {
	if len(entityNames) == 0 {
		return false, nil
	}

	mu := ps.casLocks.For(succID[:])
	mu.Lock()
	defer mu.Unlock()

	staged, ok, err := ps.stageRepairEvolveCarry(ctx, ws, succID, entityNames, rels, digestFlag)
	if err != nil || !ok {
		return false, err
	}
	defer func() {
		if staged.batch != nil {
			staged.batch.Close()
		}
	}()

	testRMWPoint("RepairEvolveEntityCarry:beforeCommit", ws, succID)

	committed, err := ps.commitStagedRepairCarry(ctx, ws, succID, entityNames, rels, digestFlag, &staged)
	if err != nil || !committed {
		return false, err
	}

	// Fund the ledgers for the carried links (see Evolve's carry for the full
	// accounting argument; DeleteEngram will decrement these when the repaired
	// successor is eventually deleted). Funding failures warn and continue,
	// matching Evolve's own funding: once the links are committed the repair
	// cannot be retried (the has-links skip fires on the next boot), so
	// aborting the round would cost the rest of the sweep without ever
	// recovering these counts — counts are best-effort across crashes on both
	// sides of the ledger.
	for _, name := range entityNames {
		if err := ps.IncrementEntityMentionCount(ctx, ws, name); err != nil {
			slog.Warn("storage: repair evolve carry: failed to fund mention count", "entity", name, "engram", succID.String(), "err", err)
		}
	}
	// Cap mirrors DeleteEngram's maxCoOccurrenceEntities.
	const maxCoOccurrenceEntities = 50
	coNames := entityNames
	if len(coNames) > maxCoOccurrenceEntities {
		coNames = coNames[:maxCoOccurrenceEntities]
	}
	for i := 0; i < len(coNames); i++ {
		for j := i + 1; j < len(coNames); j++ {
			if err := ps.IncrementEntityCoOccurrence(ctx, ws, coNames[i], coNames[j]); err != nil {
				slog.Warn("storage: repair evolve carry: failed to fund co-occurrence", "a", coNames[i], "b", coNames[j], "engram", succID.String(), "err", err)
			}
		}
	}
	return true, nil
}

type stagedRepairCarry struct {
	batch        *pebble.Batch
	guard        VaultRepairGuard
	origRawBytes []byte
	rawFlags     uint16
	revs         DigestStageRevs
	writeRels    bool
}

func (ps *PebbleStore) stageRepairEvolveCarry(ctx context.Context, ws [8]byte, succID ULID, entityNames []string, rels []RelationshipRecord, digestFlag uint16) (stagedRepairCarry, bool, error) {
	guard, err := ps.VaultRepairGuard(ws)
	if err != nil {
		return stagedRepairCarry{}, false, fmt.Errorf("repair evolve carry: vault guard: %w", err)
	}

	rawBytes, err := ps.readEngramBytes(ws, succID)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return stagedRepairCarry{}, false, nil
		}
		return stagedRepairCarry{}, false, fmt.Errorf("repair evolve carry: re-read successor: %w", err)
	}
	origRawBytes := append([]byte(nil), rawBytes...)
	curEng, err := erf.Decode(rawBytes)
	if err != nil {
		return stagedRepairCarry{}, false, fmt.Errorf("repair evolve carry: decode successor: %w", err)
	}
	hasLinks, err := ps.hasAnyKeyWithPrefix(ctx, keys.EntityEngramLinkPrefix(ws, [16]byte(succID)))
	if err != nil {
		return stagedRepairCarry{}, false, fmt.Errorf("repair evolve carry: re-check links: %w", err)
	}
	if hasLinks {
		return stagedRepairCarry{}, false, nil
	}

	raw, revs, err := ps.getDigestStateRaw(ws, [16]byte(succID))
	if err != nil && !errors.Is(err, pebble.ErrNotFound) {
		return stagedRepairCarry{}, false, fmt.Errorf("repair evolve carry: read digest flags: %w", err)
	}
	if raw&digestEntitiesFlag != 0 || revs.Entities > 0 {
		return stagedRepairCarry{}, false, nil
	}

	writeRels := len(rels) > 0 && raw&digestRelationshipsFlag == 0 && revs.Relationships == 0
	if writeRels {
		hasExistingRels, err := ps.hasAnyKeyWithPrefix(ctx, keys.RelationshipEngramPrefix(ws, [16]byte(succID)))
		if err != nil {
			return stagedRepairCarry{}, false, fmt.Errorf("repair evolve carry: re-check relationships: %w", err)
		}
		if hasExistingRels {
			writeRels = false
		}
	}

	batch, err := ps.buildRepairCarryBatch(ws, succID, curEng, rawBytes, entityNames, rels, digestFlag, raw, revs, writeRels)
	if err != nil {
		return stagedRepairCarry{}, false, err
	}
	return stagedRepairCarry{
		batch:        batch,
		guard:        guard,
		origRawBytes: origRawBytes,
		rawFlags:     raw,
		revs:         revs,
		writeRels:    writeRels,
	}, true, nil
}

func (ps *PebbleStore) buildRepairCarryBatch(ws [8]byte, succID ULID, curEng *erf.Engram, rawBytes []byte, entityNames []string, rels []RelationshipRecord, digestFlag uint16, raw uint16, revs DigestStageRevs, writeRels bool) (*pebble.Batch, error) {
	nextUpdatedAt := deterministicRepairUpdatedAt(curEng)
	if err := erf.PatchUpdatedAt(rawBytes, nextUpdatedAt); err != nil {
		return nil, fmt.Errorf("repair evolve carry: patch updated_at: %w", err)
	}

	batch := ps.db.NewBatch()
	if err := batch.Set(keys.EngramKey(ws, succID), rawBytes, nil); err != nil {
		batch.Close()
		return nil, fmt.Errorf("repair evolve carry: set engram: %w", err)
	}
	if err := batch.Set(keys.MetaKey(ws, succID), erf.MetaKeySlice(rawBytes), nil); err != nil {
		batch.Close()
		return nil, fmt.Errorf("repair evolve carry: set meta: %w", err)
	}
	for _, name := range entityNames {
		if err := writeEntityEngramLink(batch, ws, succID, name); err != nil {
			batch.Close()
			return nil, err
		}
	}
	if writeRels {
		relUpdatedAt := nextUpdatedAt.UnixNano()
		for _, rec := range rels {
			if err := ps.writeRelationshipRecordAt(batch, ws, [16]byte(succID), rec, relUpdatedAt); err != nil {
				batch.Close()
				return nil, err
			}
		}
	}
	nextFlags := raw | (digestFlag & digestEntitiesFlag) | digestEntitiesFlag
	revs.Entities++
	if writeRels {
		if digestFlag&digestRelationshipsFlag != 0 && hasSubstantiveRelationship(rels) {
			nextFlags |= digestRelationshipsFlag
		}
		revs.Relationships++
	}
	if err := ps.writeVaultDigestState(batch, ws, [16]byte(succID), nextFlags, revs); err != nil {
		batch.Close()
		return nil, fmt.Errorf("repair evolve carry: set digest flag: %w", err)
	}
	return batch, nil
}

func (ps *PebbleStore) commitStagedRepairCarry(ctx context.Context, ws [8]byte, succID ULID, entityNames []string, rels []RelationshipRecord, digestFlag uint16, staged *stagedRepairCarry) (bool, error) {
	ps.applierMu.Lock()
	defer ps.applierMu.Unlock()

	if err := ctx.Err(); err != nil {
		return false, err
	}
	curGuard, err := ps.VaultRepairGuard(ws)
	if err != nil {
		return false, fmt.Errorf("repair evolve carry: re-check vault guard: %w", err)
	}
	if curGuard != staged.guard {
		return false, nil
	}

	afterRaw, err := ps.readEngramBytes(ws, succID)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return false, nil
		}
		return false, fmt.Errorf("repair evolve carry: re-read successor: %w", err)
	}
	hasLinks, err := ps.hasAnyKeyWithPrefix(ctx, keys.EntityEngramLinkPrefix(ws, [16]byte(succID)))
	if err != nil {
		return false, fmt.Errorf("repair evolve carry: re-check links: %w", err)
	}
	if hasLinks {
		return false, nil
	}

	afterFlags, afterRevs, err := ps.getDigestStateRaw(ws, [16]byte(succID))
	if err != nil && !errors.Is(err, pebble.ErrNotFound) {
		return false, fmt.Errorf("repair evolve carry: read digest flags: %w", err)
	}
	if afterFlags&digestEntitiesFlag != 0 || afterRevs.Entities > 0 {
		return false, nil
	}

	afterWriteRels := len(rels) > 0 && afterFlags&digestRelationshipsFlag == 0 && afterRevs.Relationships == 0
	if afterWriteRels {
		hasExistingRels, err := ps.hasAnyKeyWithPrefix(ctx, keys.RelationshipEngramPrefix(ws, [16]byte(succID)))
		if err != nil {
			return false, fmt.Errorf("repair evolve carry: re-check relationships: %w", err)
		}
		if hasExistingRels {
			afterWriteRels = false
		}
	}

	if !bytes.Equal(afterRaw, staged.origRawBytes) || afterFlags != staged.rawFlags || afterRevs != staged.revs || afterWriteRels != staged.writeRels {
		curEng, err := erf.Decode(afterRaw)
		if err != nil {
			return false, fmt.Errorf("repair evolve carry: decode successor: %w", err)
		}
		rebuilt, err := ps.buildRepairCarryBatch(ws, succID, curEng, afterRaw, entityNames, rels, digestFlag, afterFlags, afterRevs, afterWriteRels)
		if err != nil {
			return false, err
		}
		staged.batch.Close()
		staged.batch = rebuilt
	}

	if err := ps.commitRepairBatch(staged.batch, pebble.NoSync); err != nil {
		return false, fmt.Errorf("repair evolve carry: commit: %w", err)
	}
	return true, nil
}

func (ps *PebbleStore) hasAnyKeyWithPrefix(ctx context.Context, pfx []byte) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	rawIter, err := PrefixIterator(ps.db, pfx)
	if err != nil {
		return false, err
	}
	iter := ps.scanIter(pfx, rawIter)
	found := iter.First()
	iterErr := iter.Error()
	closeErr := iter.Close()
	if err := errors.Join(iterErr, closeErr); err != nil {
		return false, err
	}
	return found, nil
}

func deterministicRepairUpdatedAt(eng *erf.Engram) time.Time {
	if !eng.UpdatedAt.IsZero() {
		return eng.UpdatedAt.Add(time.Nanosecond)
	}
	if !eng.CreatedAt.IsZero() {
		return eng.CreatedAt.Add(time.Nanosecond)
	}
	return time.Unix(0, 1).UTC()
}

func hasSubstantiveRelationship(rels []RelationshipRecord) bool {
	for _, rec := range rels {
		if rec.RelType != "co_occurs_with" {
			return true
		}
	}
	return false
}
