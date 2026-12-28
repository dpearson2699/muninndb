package mbp_test

import (
	"context"
	"testing"
	"time"

	"github.com/scrypster/muninndb/internal/auth"
	"github.com/scrypster/muninndb/internal/storage"
	"github.com/scrypster/muninndb/internal/stream"
	"github.com/scrypster/muninndb/internal/transport/mbp"
)

func TestMBP_ImmediateRevocationWithStreamRegistry(t *testing.T) {
	reg := stream.NewRegistry(stream.DefaultConfig())
	env := newMatrixEnvWith(t, func(srv *mbp.Server) {
		srv.SetStreamRegistry(reg)
	})
	const vault = "mbp-revoke-vault"
	if err := env.store.SetVaultConfig(auth.VaultConfig{Name: vault, Public: false}); err != nil {
		t.Fatalf("SetVaultConfig: %v", err)
	}
	token, key, err := env.store.GenerateAPIKey(vault, "mbp-idle", auth.ModeFull, nil)
	if err != nil {
		t.Fatalf("GenerateAPIKey: %v", err)
	}

	client := dialMBP(t, env.addr, token, vault)
	if r := client.request(mbp.TypePing, &mbp.PingRequest{Data: "alive"}); r.frameType != mbp.TypePong {
		t.Fatalf("initial PING = 0x%02X %q, want PONG", r.frameType, r.message)
	}

	start := time.Now()
	if err := env.store.RevokeAPIKey(vault, key.ID); err != nil {
		t.Fatalf("RevokeAPIKey: %v", err)
	}

	_ = client.conn.SetReadDeadline(time.Now().Add(time.Second))
	if f, readErr := mbp.ReadFrame(client.conn); readErr == nil {
		t.Fatalf("expected closed connection on idle revocation, got frame 0x%02X", f.Type)
	} else if ne, ok := readErr.(interface{ Timeout() bool }); ok && ne.Timeout() {
		t.Fatalf("idle MBP connection stayed open past 1s after RevokeAPIKey")
	}
	if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
		t.Fatalf("MBP immediate revocation took %v, want <500ms", elapsed)
	}
}

func TestMBPWrite_InlineRelTypeSupersedesAndConflict(t *testing.T) {
	env := newMatrixEnv(t)
	const vault = "mbp-inline-rel"
	if err := env.store.SetVaultConfig(auth.VaultConfig{Name: vault, Public: false}); err != nil {
		t.Fatalf("SetVaultConfig: %v", err)
	}
	token, _, err := env.store.GenerateAPIKey(vault, "mbp-writer", auth.ModeFull, nil)
	if err != nil {
		t.Fatalf("GenerateAPIKey: %v", err)
	}
	client := dialMBP(t, env.addr, token, vault)

	rOld := client.request(mbp.TypeWrite, &mbp.WriteRequest{
		Vault:   vault,
		Concept: "old-policy",
		Content: "Initial retention policy is 30 days.",
	})
	if rOld.frameType != mbp.TypeWriteOK {
		t.Fatalf("write old = 0x%02X %q, want WRITE_OK", rOld.frameType, rOld.message)
	}
	var oldResp mbp.WriteResponse
	if err := mbp.DecodeMsgpack(rOld.payload, &oldResp); err != nil {
		t.Fatalf("decode old WriteResponse: %v", err)
	}

	rNew := client.request(mbp.TypeWrite, &mbp.WriteRequest{
		Vault:   vault,
		Concept: "new-policy",
		Content: "Updated retention policy is 90 days.",
		Relationships: []mbp.InlineRelationship{
			{TargetID: oldResp.ID, RelType: "supersedes", Weight: 0.9},
		},
	})
	if rNew.frameType != mbp.TypeWriteOK {
		t.Fatalf("write new with rel_type supersedes = 0x%02X %q, want WRITE_OK", rNew.frameType, rNew.message)
	}

	oldID, err := storage.ParseULID(oldResp.ID)
	if err != nil {
		t.Fatalf("ParseULID: %v", err)
	}
	oldEngram, err := env.pstore.GetEngram(context.Background(), env.pstore.ResolveVaultPrefix(vault), oldID)
	if err != nil {
		t.Fatalf("GetEngram old: %v", err)
	}
	if oldEngram.ValidUntil.IsZero() {
		t.Fatalf("MBP inline rel_type=supersedes did not stamp ValidUntil on target engram %s", oldResp.ID)
	}

	rConflict := client.request(mbp.TypeWrite, &mbp.WriteRequest{
		Vault:   vault,
		Concept: "conflict-policy",
		Content: "Conflicting relation and rel_type must be rejected.",
		Relationships: []mbp.InlineRelationship{
			{TargetID: oldResp.ID, Relation: "supports", RelType: "contradicts", Weight: 0.8},
		},
	})
	if !rConflict.isError() || rConflict.code != mbp.ErrInvalidEngram {
		t.Fatalf("conflicting Relation/RelType reply = frame 0x%02X code=%d msg=%q, want ErrInvalidEngram", rConflict.frameType, rConflict.code, rConflict.message)
	}
}
