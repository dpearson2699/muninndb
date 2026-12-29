package policy_test

import (
	"errors"
	"testing"
	"time"

	"github.com/scrypster/muninndb/internal/v2/policy"
)

func TestZeroGrantAndPeerGrantAlwaysDeny(t *testing.T) {
	var zero policy.Grant
	if zero.Valid() {
		t.Fatalf("zero Grant must not be valid")
	}
	if err := zero.ValidAt(100); !errors.Is(err, policy.ErrInvalidGrant) {
		t.Fatalf("zero Grant ValidAt: got %v, want ErrInvalidGrant", err)
	}
	if err := zero.Allows(policy.OpRead, 100); !errors.Is(err, policy.ErrInvalidGrant) {
		t.Fatalf("zero Grant Allows: got %v, want ErrInvalidGrant", err)
	}

	var zeroPeer policy.PeerGrant
	if zeroPeer.Valid() {
		t.Fatalf("zero PeerGrant must not be valid")
	}
	if _, err := policy.IssuePeerGrant("", 1, [16]byte{1}, 500); !errors.Is(err, policy.ErrInvalidPeerGrant) {
		t.Fatalf("empty peer ID must fail: %v", err)
	}
	if _, err := policy.IssuePeerGrant("peer-1", 2, [16]byte{1}, 0); !errors.Is(err, policy.ErrInvalidPeerGrant) {
		t.Fatalf("zero monotonic deadline must fail: %v", err)
	}
	pg, err := policy.IssuePeerGrant("peer-1", 2, [16]byte{1}, 500)
	if err != nil || !pg.Valid() || pg.PeerID() != "peer-1" || pg.Term() != 2 || !pg.LiveAt(100) || pg.LiveAt(500) {
		t.Fatalf("valid PeerGrant failed: %+v (%v)", pg, err)
	}
	alive := true
	pgAuth, err := policy.IssuePeerGrantWithAuthority("peer-1", 2, [16]byte{1}, 500, func(int64) bool { return alive })
	if err != nil || !pgAuth.LiveAt(499) || pgAuth.LiveAt(500) {
		t.Fatalf("PeerGrant authority expiry failed: %+v (%v)", pgAuth, err)
	}
	alive = false
	if pgAuth.LiveAt(100) {
		t.Fatalf("PeerGrant liveCheck=false must deny")
	}

	var zeroRecovery policy.RecoveryGrant
	if zeroRecovery.Valid() || zeroRecovery.LiveAt(100) {
		t.Fatalf("zero RecoveryGrant must always deny")
	}
	if _, err := policy.IssueRecoveryGrant(policy.RecoveryGrantSpec{
		Operator:         "op",
		HistoryID:        [16]byte{1},
		TargetDatasetID:  [16]byte{2},
		TargetSeq:        3,
		TargetDigest:     [32]byte{3},
		ContentDigest:    [32]byte{4},
		ProofsDigest:     [32]byte{5},
		ManifestDigest:   [32]byte{6},
		ClearHalt:        true,
		ValidUntilMonoNs: 0,
	}); !errors.Is(err, policy.ErrInvalidRecoveryGrant) {
		t.Fatalf("RecoveryGrant without finite deadline must fail: %v", err)
	}
	if _, err := policy.IssueRecoveryGrant(policy.RecoveryGrantSpec{
		Operator:         "op",
		HistoryID:        [16]byte{1},
		TargetDatasetID:  [16]byte{2},
		TargetSeq:        3,
		TargetDigest:     [32]byte{3},
		ContentDigest:    [32]byte{4},
		ProofsDigest:     [32]byte{5},
		ClearHalt:        true,
		ValidUntilMonoNs: 500,
	}); !errors.Is(err, policy.ErrInvalidRecoveryGrant) {
		t.Fatalf("RecoveryGrant without ManifestDigest must fail: %v", err)
	}
	if _, err := policy.IssueRecoveryGrant(policy.RecoveryGrantSpec{
		Operator:         "op",
		HistoryID:        [16]byte{1},
		TargetDatasetID:  [16]byte{2},
		TargetSeq:        3,
		TargetDigest:     [32]byte{3},
		ContentDigest:    [32]byte{4},
		ManifestDigest:   [32]byte{6},
		ClearHalt:        true,
		ValidUntilMonoNs: 500,
	}); !errors.Is(err, policy.ErrInvalidRecoveryGrant) {
		t.Fatalf("RecoveryGrant without ProofsDigest must fail: %v", err)
	}
	recLive := true
	rg, err := policy.IssueRecoveryGrant(policy.RecoveryGrantSpec{
		Operator:         "op",
		HistoryID:        [16]byte{1},
		TargetDatasetID:  [16]byte{2},
		TargetSeq:        3,
		TargetDigest:     [32]byte{3},
		ContentDigest:    [32]byte{4},
		ProofsDigest:     [32]byte{5},
		ManifestDigest:   [32]byte{6},
		ClearHalt:        true,
		AllowRollback:    true,
		ValidUntilMonoNs: 500,
		LiveCheck:        func(int64) bool { return recLive },
	})
	if err != nil || !rg.Valid() || !rg.LiveAt(499) || rg.LiveAt(500) || rg.ProofsDigest() != [32]byte{5} || rg.ManifestDigest() != [32]byte{6} {
		t.Fatalf("valid RecoveryGrant failed: %+v (%v)", rg, err)
	}
	recLive = false
	if rg.LiveAt(100) {
		t.Fatalf("revoked RecoveryGrant must deny")
	}
}

func TestGrantModeMatrixAndManualClock(t *testing.T) {
	ds := [16]byte{1}
	vid := [16]byte{2}
	inc := [16]byte{3}
	clock := policy.NewManualClock(1000)

	if _, err := policy.IssueGrant(policy.GrantSpec{Mode: policy.ModeFull, DatasetID: ds, VaultID: vid, OpClass: policy.OpMutate}); !errors.Is(err, policy.ErrInvalidGrant) {
		t.Fatalf("P2-1: vault-scoped grant without incarnation must be rejected, got %v", err)
	}
	if _, err := policy.IssueGrant(policy.GrantSpec{Mode: policy.ModeAdmin, DatasetID: ds, OpClass: policy.OpAdmin}); err != nil {
		t.Fatalf("dataset-level admin grant (VaultID=0) must succeed: %v", err)
	}

	if _, err := policy.IssueGrant(policy.GrantSpec{Mode: policy.ModeObserve, DatasetID: ds, VaultID: vid, Incarnation: inc, OpClass: policy.OpAppend}); !errors.Is(err, policy.ErrPermissionDenied) {
		t.Fatalf("Observe mode must not issue OpAppend, got %v", err)
	}
	if _, err := policy.IssueGrant(policy.GrantSpec{Mode: policy.ModeAppend, DatasetID: ds, VaultID: vid, Incarnation: inc, OpClass: policy.OpMutate}); !errors.Is(err, policy.ErrPermissionDenied) {
		t.Fatalf("Append mode must not issue OpMutate, got %v", err)
	}
	if _, err := policy.IssueGrant(policy.GrantSpec{Mode: policy.ModeWrite, DatasetID: ds, VaultID: vid, Incarnation: inc, OpClass: policy.OpRead}); !errors.Is(err, policy.ErrPermissionDenied) {
		t.Fatalf("Write mode must not issue OpRead, got %v", err)
	}

	g, err := policy.IssueGrant(policy.GrantSpec{
		Principal:   "p",
		Mode:        policy.ModeFull,
		DatasetID:   ds,
		VaultID:     vid,
		Incarnation: inc,
		OpClass:     policy.OpMutate,
		HasExpiry:   true,
		ExpiresAtNs: clock.NowUnixNano() + int64(time.Second),
	})
	if err != nil || !g.Valid() {
		t.Fatalf("IssueGrant full failed: %v", err)
	}
	if err := g.Allows(policy.OpMutate, clock.NowUnixNano()); err != nil {
		t.Fatalf("expected Allows before expiry, got %v", err)
	}
	clock.Advance(2 * time.Second)
	if err := g.Allows(policy.OpRead, clock.NowUnixNano()); !errors.Is(err, policy.ErrGrantExpired) {
		t.Fatalf("expected ErrGrantExpired after advancing clock, got %v", err)
	}
}
