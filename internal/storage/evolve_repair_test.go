package storage

import (
	"context"
	"testing"
	"time"

	"github.com/cockroachdb/pebble"
	"github.com/scrypster/muninndb/internal/prefix"
	"github.com/scrypster/muninndb/internal/storage/keys"
	"github.com/stretchr/testify/require"
)

func TestRepairEvolveEntityCarry_MidIteratorErrorAbortsWithoutOverwriting(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	ws := store.VaultPrefix("repair-iter-err")
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)

	succID := NewULID()
	_, err := store.WriteEngram(ctx, ws, &Engram{
		ID:         succID,
		Concept:    "successor",
		Content:    "successor with edited relationship",
		Confidence: 1.0,
		Stability:  30.0,
		State:      StateActive,
		CreatedAt:  now,
		UpdatedAt:  now,
		LastAccess: now,
	})
	require.NoError(t, err)

	editedRel := RelationshipRecord{
		FromEntity: "Ada",
		ToEntity:   "Engine",
		RelType:    "designed",
		Weight:     0.95,
		Source:     "mcp_agent",
	}
	require.NoError(t, store.UpsertRelationshipRecord(ctx, ws, succID, editedRel))

	predRel := RelationshipRecord{
		FromEntity: "Ada",
		ToEntity:   "Engine",
		RelType:    "designed",
		Weight:     0.40,
		Source:     "inline",
	}

	store.iterFault = func(scanPrefix []byte, it scanIterator) scanIterator {
		if len(scanPrefix) > 0 && scanPrefix[0] == prefix.Relationship {
			return &truncatingIter{scanIterator: it, remaining: 0}
		}
		return nil
	}

	did, err := store.RepairEvolveEntityCarry(
		ctx, ws, succID,
		[]string{"Ada", "Engine"},
		[]RelationshipRecord{predRel},
		digestEntitiesFlag|digestRelationshipsFlag,
	)
	store.iterFault = nil
	require.ErrorIs(t, err, errInjectedScan)
	require.False(t, did)

	var rels []RelationshipRecord
	require.NoError(t, store.ScanEngramRelationships(ctx, ws, succID, func(r RelationshipRecord) error {
		rels = append(rels, r)
		return nil
	}))
	require.Len(t, rels, 1)
	require.InDelta(t, float32(0.95), rels[0].Weight, 1e-6, "edited relationship weight must not be overwritten")
	require.Equal(t, "mcp_agent", rels[0].Source, "edited relationship source must not be overwritten")

	var entities []string
	require.NoError(t, store.ScanEngramEntities(ctx, ws, succID, func(name string) error {
		entities = append(entities, name)
		return nil
	}))
	require.Empty(t, entities, "failed repair must not commit entity links")

	_, _, stateErr := store.GetDigestState(ctx, ws, succID)
	require.ErrorIs(t, stateErr, pebble.ErrNotFound, "failed repair must not stamp digest state")
}

func TestRepairEvolveEntityCarry_MidIteratorErrorOnEntityCheckAndPredecessorScans(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	ws := store.VaultPrefix("repair-entity-iter-err")
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)

	predID := NewULID()
	succID := NewULID()
	for _, id := range []ULID{predID, succID} {
		_, err := store.WriteEngram(ctx, ws, &Engram{
			ID:         id,
			Concept:    "item",
			Content:    "body",
			Confidence: 1.0,
			Stability:  30.0,
			State:      StateActive,
			CreatedAt:  now,
			UpdatedAt:  now,
			LastAccess: now,
		})
		require.NoError(t, err)
	}
	require.NoError(t, store.WriteEntityEngramLink(ctx, ws, predID, "Alpha"))
	require.NoError(t, store.WriteEntityEngramLink(ctx, ws, predID, "Beta"))
	require.NoError(t, store.UpsertRelationshipRecord(ctx, ws, predID, RelationshipRecord{
		FromEntity: "Alpha", ToEntity: "Beta", RelType: "calls", Weight: 0.8, Source: "inline",
	}))
	require.NoError(t, store.UpsertRelationshipRecord(ctx, ws, predID, RelationshipRecord{
		FromEntity: "Beta", ToEntity: "Alpha", RelType: "returns_to", Weight: 0.7, Source: "inline",
	}))

	store.iterFault = func(scanPrefix []byte, it scanIterator) scanIterator {
		if len(scanPrefix) > 0 && scanPrefix[0] == prefix.EntityEngramLink {
			return &truncatingIter{scanIterator: it, remaining: 1}
		}
		return nil
	}
	var seenEntities []string
	err := store.ScanEngramEntities(ctx, ws, predID, func(name string) error {
		seenEntities = append(seenEntities, name)
		return nil
	})
	store.iterFault = nil
	require.ErrorIs(t, err, errInjectedScan)
	require.Len(t, seenEntities, 1)

	store.iterFault = func(scanPrefix []byte, it scanIterator) scanIterator {
		if len(scanPrefix) > 0 && scanPrefix[0] == prefix.Relationship {
			return &truncatingIter{scanIterator: it, remaining: 1}
		}
		return nil
	}
	var seenRels []RelationshipRecord
	err = store.ScanEngramRelationships(ctx, ws, predID, func(rec RelationshipRecord) error {
		seenRels = append(seenRels, rec)
		return nil
	})
	store.iterFault = nil
	require.ErrorIs(t, err, errInjectedScan)
	require.Len(t, seenRels, 1)

	succWithLink := NewULID()
	_, err = store.WriteEngram(ctx, ws, &Engram{
		ID:         succWithLink,
		Concept:    "item-with-link",
		Content:    "body",
		Confidence: 1.0,
		Stability:  30.0,
		State:      StateActive,
		CreatedAt:  now,
		UpdatedAt:  now,
		LastAccess: now,
	})
	require.NoError(t, err)
	require.NoError(t, store.WriteEntityEngramLink(ctx, ws, succWithLink, "ExistingEntity"))

	store.iterFault = func(scanPrefix []byte, it scanIterator) scanIterator {
		if len(scanPrefix) > 0 && scanPrefix[0] == prefix.EntityEngramLink {
			return &truncatingIter{scanIterator: it, remaining: 0}
		}
		return nil
	}
	did, err := store.RepairEvolveEntityCarry(ctx, ws, succWithLink, []string{"Alpha"}, nil, digestEntitiesFlag)
	store.iterFault = nil
	require.ErrorIs(t, err, errInjectedScan)
	require.False(t, did)

	var keptEntities []string
	require.NoError(t, store.ScanEngramEntities(ctx, ws, succWithLink, func(name string) error {
		keptEntities = append(keptEntities, name)
		return nil
	}))
	require.Equal(t, []string{"ExistingEntity"}, keptEntities, "failed entity check must not overwrite or append to existing links")

	corruptKey := keys.RelationshipKey(ws, [16]byte(succID), keys.EntityNameHash("Alpha"), keys.PredicateHash("calls"), keys.EntityNameHash("Beta"))
	require.NoError(t, store.db.Set(corruptKey, []byte{0xff, 0x00, 0xfe}, pebble.NoSync))
	did, err = store.RepairEvolveEntityCarry(ctx, ws, succID, []string{"Alpha", "Beta"}, []RelationshipRecord{
		{FromEntity: "Alpha", ToEntity: "Beta", RelType: "calls", Weight: 0.4, Source: "inline"},
	}, digestEntitiesFlag|digestRelationshipsFlag)
	require.NoError(t, err)
	require.True(t, did)

	rawVal, closer, getErr := store.db.Get(corruptKey)
	require.NoError(t, getErr)
	gotBytes := append([]byte(nil), rawVal...)
	_ = closer.Close()
	require.Equal(t, []byte{0xff, 0x00, 0xfe}, gotBytes, "strict target existence check must not overwrite an existing undecodable relationship row")

	flags, revs, err := store.GetDigestState(ctx, ws, succID)
	require.NoError(t, err)
	require.NotZero(t, flags&digestEntitiesFlag)
	require.Zero(t, flags&digestRelationshipsFlag)
	require.Equal(t, uint64(0), revs.Relationships)

	require.NoError(t, store.UpsertRelationshipRecord(ctx, ws, succID, RelationshipRecord{
		FromEntity: "Alpha", ToEntity: "Beta", RelType: "invokes", Weight: 0.7, Source: "inline",
	}))
	require.NoError(t, store.UpsertRelationshipRecord(ctx, ws, succID, RelationshipRecord{
		FromEntity: "Beta", ToEntity: "Alpha", RelType: "notifies", Weight: 0.6, Source: "inline",
	}))

	var tolerant []RelationshipRecord
	require.NoError(t, store.ScanEngramRelationships(ctx, ws, succID, func(rec RelationshipRecord) error {
		tolerant = append(tolerant, rec)
		return nil
	}))
	require.Len(t, tolerant, 2, "tolerant scan must skip malformed row and yield remaining valid rows")

	var strictSeen []RelationshipRecord
	err = store.ScanEngramRelationshipsStrict(ctx, ws, succID, func(rec RelationshipRecord) error {
		strictSeen = append(strictSeen, rec)
		return nil
	})
	require.Error(t, err, "strict scan must abort on malformed relationship row")
}
