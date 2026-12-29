package storage

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"runtime"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"
	"unsafe"

	"github.com/cockroachdb/pebble/vfs"
	"github.com/scrypster/muninndb/internal/v2/codec"
	"github.com/scrypster/muninndb/internal/v2/lineage"
	"github.com/scrypster/muninndb/internal/v2/policy"
	"github.com/scrypster/muninndb/internal/v2/prefix"
)

func buildRawStagedSnapshotForTest(
	t *testing.T,
	manifest SnapshotManifest,
	rows []KV,
	proofs []codec.ReplicationChainProof,
) *VerifiedSnapshot {
	t.Helper()
	sf, err := createPrivateMemStagedFile()
	if err != nil {
		t.Fatalf("createPrivateMemStagedFile: %v", err)
	}
	bw := bufio.NewWriterSize(sf.writer, snapshotBufferBytes)
	if _, err := bw.Write(snapshotStageMagic[:]); err != nil {
		sf.abort()
		t.Fatal(err)
	}
	written := int64(len(snapshotStageMagic))
	kvHasher := sha256.New()
	var lenBuf [8]byte
	for _, kv := range rows {
		writeKVToHash(kvHasher, kv.Key, kv.Value)
		binary.BigEndian.PutUint32(lenBuf[0:4], uint32(len(kv.Key)))
		binary.BigEndian.PutUint32(lenBuf[4:8], uint32(len(kv.Value)))
		if _, err := bw.Write(lenBuf[:]); err != nil {
			sf.abort()
			t.Fatal(err)
		}
		if _, err := bw.Write(kv.Key); err != nil {
			sf.abort()
			t.Fatal(err)
		}
		if _, err := bw.Write(kv.Value); err != nil {
			sf.abort()
			t.Fatal(err)
		}
		written += 8 + int64(len(kv.Key)) + int64(len(kv.Value))
	}
	var kvSum [32]byte
	kvHasher.Sum(kvSum[:0])
	binary.BigEndian.PutUint32(lenBuf[0:4], snapshotStageFooter)
	if _, err := bw.Write(lenBuf[0:4]); err != nil {
		sf.abort()
		t.Fatal(err)
	}
	if _, err := bw.Write(kvSum[:]); err != nil {
		sf.abort()
		t.Fatal(err)
	}
	written += 4 + 32
	proofsOffset := written

	proofHasher := sha256.New()
	var pBuf [snapshotProofFixedBytes]byte
	for _, p := range proofs {
		encodeFixedProof(&pBuf, p)
		proofHasher.Write(pBuf[:])
		if err := bw.WriteByte(snapshotProofTagRecord); err != nil {
			sf.abort()
			t.Fatal(err)
		}
		if _, err := bw.Write(pBuf[:]); err != nil {
			sf.abort()
			t.Fatal(err)
		}
	}
	var proofsSum [32]byte
	proofHasher.Sum(proofsSum[:0])
	if err := bw.WriteByte(snapshotProofTagFooter); err != nil {
		sf.abort()
		t.Fatal(err)
	}
	if _, err := bw.Write(proofsSum[:]); err != nil {
		sf.abort()
		t.Fatal(err)
	}
	if err := bw.Flush(); err != nil {
		sf.abort()
		t.Fatal(err)
	}
	if err := sf.syncAndClose(); err != nil {
		sf.remove()
		t.Fatal(err)
	}
	snap := &VerifiedSnapshot{
		verified:     true,
		manifest:     cloneSnapshotManifest(manifest),
		fs:           sf.fs,
		path:         sf.path,
		proofsOffset: proofsOffset,
		cleanup:      true,
	}
	t.Cleanup(func() { _ = snap.Close() })
	return snap
}

func makeHardDeleteGapFixture(t *testing.T, name string, auth SnapshotAuthenticator) (
	clock *policy.ManualClock,
	historyID [16]byte,
	datasetID [16]byte,
	leader *Store,
	follower *Store,
	vcRes CreateVaultResult,
	full policy.Grant,
	idA, idB, idC [16]byte,
	snap *VerifiedSnapshot,
) {
	t.Helper()
	ctx := context.Background()
	clock, historyID, datasetID, leader, follower = openClusterPairR3(t, name, auth)

	admin, _ := policy.IssueGrant(policy.GrantSpec{
		Principal: "admin",
		Mode:      policy.ModeAdmin,
		DatasetID: datasetID,
		OpClass:   policy.OpAdmin,
	})
	pv, _ := PrepareCreateVault("gap-vault", clock)
	vc, err := leader.Submit(ctx, admin, pv)
	if err != nil {
		t.Fatal(err)
	}
	vcRes = vc.Result.(CreateVaultResult)
	full, _ = policy.IssueGrant(policy.GrantSpec{
		Principal:   "user",
		Mode:        policy.ModeFull,
		DatasetID:   datasetID,
		VaultID:     vcRes.VaultID,
		Incarnation: vcRes.IncarnationID,
		OpClass:     policy.OpMutate,
	})

	idA = NewULIDAt(clock.NowUnixNano() + 10)
	idB = NewULIDAt(clock.NowUnixNano() + 20)
	idC = NewULIDAt(clock.NowUnixNano() + 30)

	for _, item := range []struct {
		id      [16]byte
		concept string
		content string
	}{
		{idA, "mem-a", "active memory A at ord 0"},
		{idB, "mem-b", "soft-deleted memory B at ord 1"},
		{idC, "mem-c", "hard-deleted memory C at ord 2"},
	} {
		pm, err := PrepareRemember(RememberInput{
			ID:      item.id,
			Concept: item.concept,
			Content: item.content,
		}, clock)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := leader.Submit(ctx, full, pm); err != nil {
			t.Fatal(err)
		}
	}

	pSD, _ := PrepareSoftDelete(idB, nil)
	if _, err := leader.Submit(ctx, full, pSD); err != nil {
		t.Fatal(err)
	}
	pHD, _ := PrepareHardDelete(idC)
	if _, err := leader.Submit(ctx, full, pHD); err != nil {
		t.Fatal(err)
	}

	snap, err = leader.ExportSnapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = snap.Close() })
	return
}

func TestR6_P2_1_SnapshotUniqueOrdinalsWithHardDeleteGaps(t *testing.T) {
	ctx := context.Background()
	auth := testSnapshotAuth(t)
	clock, historyID, datasetID, _, follower, vcRes, full, idA, idB, idC, snapValid := makeHardDeleteGapFixture(t, "r6-p21", auth)

	mBase := snapValid.Manifest()
	rowsBase := readSnapshotRows(t, snapValid)
	proofsBase := readSnapshotProofs(t, snapValid)

	peer, _ := policy.IssuePeerGrant("node-1", 1, historyID, clock.MonotonicNano()+int64(time.Hour))

	stagedValid, err := StageSnapshot(ctx, mBase, NewSliceSnapshotIterator(rowsBase), NewSliceProofIterator(proofsBase), auth, vfs.NewMem(), "valid-gap")
	if err != nil {
		t.Fatalf("valid non-contiguous snapshot failed StageSnapshot: %v", err)
	}
	defer stagedValid.Close()

	if err := follower.InstallSnapshot(ctx, peer, stagedValid); err != nil {
		t.Fatalf("valid non-contiguous snapshot failed InstallSnapshot: %v", err)
	}

	v, err := follower.Pin(ctx, full)
	if err != nil {
		t.Fatal(err)
	}
	retiredA, err := v.Memories().IsRetired(idA)
	if err != nil || retiredA {
		v.Close()
		t.Fatalf("active memory A should not be retired: retired=%v err=%v", retiredA, err)
	}
	retiredB, err := v.Memories().IsRetired(idB)
	if err != nil || !retiredB {
		v.Close()
		t.Fatalf("soft-deleted memory B should be retired: retired=%v err=%v", retiredB, err)
	}
	hdC, err := v.Memories().IsHardDeleted(idC)
	if err != nil || !hdC {
		v.Close()
		t.Fatalf("hard-deleted memory C should have fence: hd=%v err=%v", hdC, err)
	}
	stats, err := v.Stats()
	v.Close()
	if err != nil || stats.Total != 2 || stats.Retired != 1 || stats.NextOrdinal != 3 {
		t.Fatalf("unexpected stats after valid install: %+v (err=%v)", stats, err)
	}

	scope := prefix.Scope{
		DatasetID:     prefix.ID16(datasetID),
		VaultID:       prefix.ID16(vcRes.VaultID),
		IncarnationID: prefix.ID16(vcRes.IncarnationID),
	}
	hdrAKey := prefix.HeaderV2Key(scope, prefix.ID16(idA))
	denseAKey := prefix.DenseOrdinalKey(scope, prefix.ID16(idA))

	mutated := make([]KV, len(rowsBase))
	copy(mutated, rowsBase)
	mutHdr := false
	mutDense := false
	for i, kv := range mutated {
		if bytes.Equal(kv.Key, hdrAKey) {
			hdr, err := codec.DecodeHeaderV2(kv.Value)
			if err != nil {
				t.Fatal(err)
			}
			hdr.DenseOrdinal = 1
			enc, err := codec.EncodeHeaderV2(hdr)
			if err != nil {
				t.Fatal(err)
			}
			mutated[i] = KV{Key: kv.Key, Value: enc}
			mutHdr = true
		} else if bytes.Equal(kv.Key, denseAKey) {
			enc, err := codec.EncodeDenseOrdinal(1)
			if err != nil {
				t.Fatal(err)
			}
			mutated[i] = KV{Key: kv.Key, Value: enc}
			mutDense = true
		}
	}
	if !mutHdr || !mutDense {
		t.Fatalf("failed to mutate both header (%v) and dense ordinal (%v)", mutHdr, mutDense)
	}

	mBad, err := buildTestSnapshotManifest(datasetID, historyID, mBase.Term, mBase.LeaderID, mBase.Position, proofsBase, mutated, auth)
	if err != nil {
		t.Fatal(err)
	}

	if _, err := StageSnapshot(ctx, mBad, NewSliceSnapshotIterator(mutated), NewSliceProofIterator(proofsBase), auth, vfs.NewMem(), "dup-ord"); !errors.Is(err, ErrReplicationDigest) {
		t.Fatalf("StageSnapshot must reject duplicate retained ordinal 1 with ErrReplicationDigest, got %v", err)
	}

	freshFollower, err := Open(Options{
		Path:             "r6-p21-fresh-follower",
		FS:               vfs.NewMem(),
		Clock:            clock,
		DatasetID:        datasetID,
		HistoryID:        historyID,
		SnapshotAuth:     auth,
		GroupCommitDelay: -1,
		InitialRole: RoleFence{
			Role:              RoleFollower,
			LeaderID:          "node-1",
			Term:              1,
			HistoryID:         historyID,
			LeaseValidUntilNs: clock.MonotonicNano() + int64(time.Hour),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer freshFollower.Close()

	rawBad := buildRawStagedSnapshotForTest(t, mBad, mutated, proofsBase)
	if err := freshFollower.InstallSnapshot(ctx, peer, rawBad); !errors.Is(err, ErrReplicationDigest) {
		t.Fatalf("InstallSnapshot must reject duplicate retained ordinal 1 before publication with ErrReplicationDigest, got %v", err)
	}
	if _, err := freshFollower.Pin(ctx, full); !errors.Is(err, ErrVaultNotFound) {
		t.Fatalf("rejected duplicate-ordinal snapshot must not publish vault, got %v", err)
	}

	clock2, hist2, ds2, leader2, follower2 := openClusterPairR3(t, "r6-p21-midgap", auth)
	admin2, _ := policy.IssueGrant(policy.GrantSpec{Principal: "admin", Mode: policy.ModeAdmin, DatasetID: ds2, OpClass: policy.OpAdmin})
	pv2, _ := PrepareCreateVault("mid-gap", clock2)
	vc2, err := leader2.Submit(ctx, admin2, pv2)
	if err != nil {
		t.Fatal(err)
	}
	vc2Res := vc2.Result.(CreateVaultResult)
	full2, _ := policy.IssueGrant(policy.GrantSpec{Principal: "u", Mode: policy.ModeFull, DatasetID: ds2, VaultID: vc2Res.VaultID, Incarnation: vc2Res.IncarnationID, OpClass: policy.OpMutate})
	m0 := NewULIDAt(clock2.NowUnixNano() + 1)
	m1 := NewULIDAt(clock2.NowUnixNano() + 2)
	m2 := NewULIDAt(clock2.NowUnixNano() + 3)
	for _, id := range [][16]byte{m0, m1, m2} {
		p, _ := PrepareRemember(RememberInput{ID: id, Concept: "c", Content: "b"}, clock2)
		if _, err := leader2.Submit(ctx, full2, p); err != nil {
			t.Fatal(err)
		}
	}
	pDel1, _ := PrepareHardDelete(m1)
	if _, err := leader2.Submit(ctx, full2, pDel1); err != nil {
		t.Fatal(err)
	}
	snapMidGap, err := leader2.ExportSnapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer snapMidGap.Close()
	peer2, _ := policy.IssuePeerGrant("node-1", 1, hist2, clock2.MonotonicNano()+int64(time.Hour))
	if err := follower2.InstallSnapshot(ctx, peer2, snapMidGap); err != nil {
		t.Fatalf("valid middle-gap snapshot (0, [gap 1], 2) failed InstallSnapshot: %v", err)
	}

	vt := &vaultRefTrack{seenOrdinals: make(map[uint64]*[64]uint64)}
	if !vt.markOrdinalSeen(0) || !vt.markOrdinalSeen(4095) || !vt.markOrdinalSeen(4096) || !vt.markOrdinalSeen(1<<60) {
		t.Fatalf("sparse paged ordinal bitset rejected distinct ordinals")
	}
	if vt.markOrdinalSeen(4096) || vt.markOrdinalSeen(1<<60) {
		t.Fatalf("sparse paged ordinal bitset failed to reject duplicate high-page ordinal")
	}
	if len(vt.seenOrdinals) != 3 {
		t.Fatalf("expected exactly 3 sparse pages allocated, got %d", len(vt.seenOrdinals))
	}
}

func TestR6_P2_2_SnapshotHeaderAndHardDeleteFenceDisjoint(t *testing.T) {
	ctx := context.Background()
	auth := testSnapshotAuth(t)
	clock, historyID, datasetID, _, follower, vcRes, full, idA, idB, idC, snapValid := makeHardDeleteGapFixture(t, "r6-p22", auth)

	mBase := snapValid.Manifest()
	rowsBase := readSnapshotRows(t, snapValid)
	proofsBase := readSnapshotProofs(t, snapValid)
	peer, _ := policy.IssuePeerGrant("node-1", 1, historyID, clock.MonotonicNano()+int64(time.Hour))

	if err := follower.InstallSnapshot(ctx, peer, snapValid); err != nil {
		t.Fatalf("valid hard-delete vault snapshot failed to install: %v", err)
	}
	vValid, err := follower.Pin(ctx, full)
	if err != nil {
		t.Fatal(err)
	}
	if hdA, err := vValid.Memories().IsHardDeleted(idA); err != nil || hdA {
		vValid.Close()
		t.Fatalf("active memory A should not be hard-deleted: %v %v", hdA, err)
	}
	if hdC, err := vValid.Memories().IsHardDeleted(idC); err != nil || !hdC {
		vValid.Close()
		t.Fatalf("hard-deleted memory C should remain fenced: %v %v", hdC, err)
	}
	vValid.Close()

	scope := prefix.Scope{
		DatasetID:     prefix.ID16(datasetID),
		VaultID:       prefix.ID16(vcRes.VaultID),
		IncarnationID: prefix.ID16(vcRes.IncarnationID),
	}
	fenceCKey := prefix.HardDeleteFenceKey(scope, prefix.ID16(idC))

	for _, tc := range []struct {
		name     string
		targetID [16]byte
	}{
		{name: "overlap-active-A", targetID: idA},
		{name: "overlap-retired-B", targetID: idB},
	} {
		targetFenceKey := prefix.HardDeleteFenceKey(scope, prefix.ID16(tc.targetID))
		mutated := make([]KV, len(rowsBase))
		copy(mutated, rowsBase)
		moved := false
		for i, kv := range mutated {
			if bytes.Equal(kv.Key, fenceCKey) {
				mutated[i] = KV{Key: targetFenceKey, Value: kv.Value}
				moved = true
			}
		}
		if !moved {
			t.Fatalf("%s: expected HardDeleteFence for C in exported snapshot", tc.name)
		}
		sort.Slice(mutated, func(i, j int) bool {
			return bytes.Compare(mutated[i].Key, mutated[j].Key) < 0
		})

		mBad, err := buildTestSnapshotManifest(datasetID, historyID, mBase.Term, mBase.LeaderID, mBase.Position, proofsBase, mutated, auth)
		if err != nil {
			t.Fatal(err)
		}

		if _, err := StageSnapshot(ctx, mBad, NewSliceSnapshotIterator(mutated), NewSliceProofIterator(proofsBase), auth, vfs.NewMem(), tc.name); !errors.Is(err, ErrReplicationDigest) {
			t.Fatalf("%s: StageSnapshot must reject overlapping HardDeleteFence with ErrReplicationDigest, got %v", tc.name, err)
		}

		freshFollower, err := Open(Options{
			Path:             "r6-p22-" + tc.name,
			FS:               vfs.NewMem(),
			Clock:            clock,
			DatasetID:        datasetID,
			HistoryID:        historyID,
			SnapshotAuth:     auth,
			GroupCommitDelay: -1,
			InitialRole: RoleFence{
				Role:              RoleFollower,
				LeaderID:          "node-1",
				Term:              1,
				HistoryID:         historyID,
				LeaseValidUntilNs: clock.MonotonicNano() + int64(time.Hour),
			},
		})
		if err != nil {
			t.Fatal(err)
		}

		rawBad := buildRawStagedSnapshotForTest(t, mBad, mutated, proofsBase)
		err = freshFollower.InstallSnapshot(ctx, peer, rawBad)
		if !errors.Is(err, ErrReplicationDigest) {
			freshFollower.Close()
			t.Fatalf("%s: InstallSnapshot must reject overlapping HardDeleteFence before publication with ErrReplicationDigest, got %v", tc.name, err)
		}
		if _, err := freshFollower.Pin(ctx, full); !errors.Is(err, ErrVaultNotFound) {
			freshFollower.Close()
			t.Fatalf("%s: rejected overlapping-fence snapshot must not publish vault, got %v", tc.name, err)
		}
		freshFollower.Close()
	}

	clock2, hist2, ds2, leader2, follower2 := openClusterPairR3(t, "r6-p22-lowfence", auth)
	admin2, _ := policy.IssueGrant(policy.GrantSpec{Principal: "admin", Mode: policy.ModeAdmin, DatasetID: ds2, OpClass: policy.OpAdmin})
	pv2, _ := PrepareCreateVault("low-fence", clock2)
	vc2, err := leader2.Submit(ctx, admin2, pv2)
	if err != nil {
		t.Fatal(err)
	}
	vc2Res := vc2.Result.(CreateVaultResult)
	full2, _ := policy.IssueGrant(policy.GrantSpec{Principal: "u", Mode: policy.ModeFull, DatasetID: ds2, VaultID: vc2Res.VaultID, Incarnation: vc2Res.IncarnationID, OpClass: policy.OpMutate})
	idLow := NewULIDAt(clock2.NowUnixNano() + 1)
	idHigh := NewULIDAt(clock2.NowUnixNano() + 100)
	for _, id := range [][16]byte{idLow, idHigh} {
		p, _ := PrepareRemember(RememberInput{ID: id, Concept: "c", Content: "b"}, clock2)
		if _, err := leader2.Submit(ctx, full2, p); err != nil {
			t.Fatal(err)
		}
	}
	pDelLow, _ := PrepareHardDelete(idLow)
	if _, err := leader2.Submit(ctx, full2, pDelLow); err != nil {
		t.Fatal(err)
	}
	snapLow, err := leader2.ExportSnapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer snapLow.Close()
	peer2, _ := policy.IssuePeerGrant("node-1", 1, hist2, clock2.MonotonicNano()+int64(time.Hour))
	if err := follower2.InstallSnapshot(ctx, peer2, snapLow); err != nil {
		t.Fatalf("valid snapshot with fence ID < retained header ID failed InstallSnapshot: %v", err)
	}
}

func encodeRawOversizedWorkJobForTest(t *testing.T, j codec.WorkJob) []byte {
	t.Helper()
	var buf bytes.Buffer
	var u64 [8]byte
	var u32 [4]byte
	var u16 [2]byte
	buf.WriteByte(j.Stage)
	buf.Write(j.SpaceID[:])
	buf.Write(j.EngramID[:])
	binary.BigEndian.PutUint64(u64[:], j.InputRev)
	buf.Write(u64[:])
	binary.BigEndian.PutUint32(u32[:], uint32(len(j.ClaimToken)))
	buf.Write(u32[:])
	buf.WriteString(j.ClaimToken)
	binary.BigEndian.PutUint64(u64[:], j.ProviderGen)
	buf.Write(u64[:])
	binary.BigEndian.PutUint64(u64[:], j.LeaderTerm)
	buf.Write(u64[:])
	binary.BigEndian.PutUint64(u64[:], uint64(j.ClaimedAtNs))
	buf.Write(u64[:])
	binary.BigEndian.PutUint64(u64[:], uint64(j.DueAtNs))
	buf.Write(u64[:])
	binary.BigEndian.PutUint16(u16[:], j.InvalidatedFields)
	buf.Write(u16[:])
	raw, err := codec.EncodeEnvelope(codec.KindWorkJob, codec.CurrentVersion, buf.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func encodeRawOversizedDigestStateForTest(t *testing.T, d codec.DigestState) []byte {
	t.Helper()
	var buf bytes.Buffer
	var u64 [8]byte
	var u32 [4]byte
	buf.WriteByte(d.Stage)
	binary.BigEndian.PutUint64(u64[:], d.InputRev)
	buf.Write(u64[:])
	binary.BigEndian.PutUint64(u64[:], d.StageRev)
	buf.Write(u64[:])
	buf.WriteByte(d.Status)
	binary.BigEndian.PutUint64(u64[:], uint64(d.UpdatedAtNs))
	buf.Write(u64[:])
	binary.BigEndian.PutUint64(u64[:], d.ProviderGen)
	buf.Write(u64[:])
	binary.BigEndian.PutUint32(u32[:], uint32(len(d.ClaimToken)))
	buf.Write(u32[:])
	buf.WriteString(d.ClaimToken)
	binary.BigEndian.PutUint64(u64[:], d.LeaderTerm)
	buf.Write(u64[:])
	binary.BigEndian.PutUint32(u32[:], uint32(len(d.Detail)))
	buf.Write(u32[:])
	buf.WriteString(d.Detail)
	binary.BigEndian.PutUint64(u64[:], d.FencedInputRev)
	buf.Write(u64[:])
	binary.BigEndian.PutUint64(u64[:], d.FencedProviderGen)
	buf.Write(u64[:])
	binary.BigEndian.PutUint64(u64[:], d.FencedLeaderTerm)
	buf.Write(u64[:])
	binary.BigEndian.PutUint32(u32[:], uint32(len(d.FencedClaimToken)))
	buf.Write(u32[:])
	buf.WriteString(d.FencedClaimToken)
	raw, err := codec.EncodeEnvelope(codec.KindDigestState, codec.CurrentVersion, buf.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func TestR6_P2_3_ClaimTokenBoundedAcrossPrepareCodecReplicationAndSnapshots(t *testing.T) {
	ctx := context.Background()
	auth := testSnapshotAuth(t)
	clock, historyID, datasetID, leader, follower := openClusterPairR3(t, "r6-p23", auth)

	admin, _ := policy.IssueGrant(policy.GrantSpec{Principal: "admin", Mode: policy.ModeAdmin, DatasetID: datasetID, OpClass: policy.OpAdmin})
	pv, _ := PrepareCreateVault("claim-bounds", clock)
	vc, err := leader.Submit(ctx, admin, pv)
	if err != nil {
		t.Fatal(err)
	}
	vcRes := vc.Result.(CreateVaultResult)
	full, _ := policy.IssueGrant(policy.GrantSpec{Principal: "u", Mode: policy.ModeFull, DatasetID: datasetID, VaultID: vcRes.VaultID, Incarnation: vcRes.IncarnationID, OpClass: policy.OpMutate})

	spaceA := sha256.Sum256([]byte("space-a"))
	spaceB := sha256.Sum256([]byte("space-b"))
	rev1 := uint64(1)
	oversized := strings.Repeat("x", codec.MaxClaimTokenBytes+1)
	maxTok1 := strings.Repeat("1", codec.MaxClaimTokenBytes)
	maxTok2 := strings.Repeat("2", codec.MaxClaimTokenBytes)

	createMem := func(concept string) [16]byte {
		pm, err := PrepareRemember(RememberInput{Concept: concept, Content: "body for " + concept}, clock)
		if err != nil {
			t.Fatal(err)
		}
		cm, err := leader.Submit(ctx, full, pm)
		if err != nil {
			t.Fatal(err)
		}
		return cm.Result.(RememberResult).ID
	}

	idSoft := createMem("soft-del-at-limit")
	idManual := createMem("manual-update-at-limit")
	idEvolve := createMem("lineage-retire-at-limit")

	if _, err := PrepareClaimEnrichment(ClaimEnrichmentInput{
		ID:               idSoft,
		Stage:            1,
		SpaceID:          spaceA,
		ExpectedInputRev: &rev1,
		ClaimToken:       oversized,
		ProviderGen:      1,
		ExpectedTerm:     1,
	}); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("PrepareClaimEnrichment >MaxClaimTokenBytes must fail ErrTooLarge, got %v", err)
	}
	sum := "s"
	if _, err := PrepareApplyEnrichment(EnrichmentInput{
		ID:               idSoft,
		Stage:            1,
		SpaceID:          spaceA,
		IsWorker:         true,
		ClaimToken:       oversized,
		ExpectedInputRev: &rev1,
		ProviderGen:      1,
		ExpectedTerm:     1,
		Summary:          &sum,
	}); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("PrepareApplyEnrichment >MaxClaimTokenBytes must fail ErrTooLarge, got %v", err)
	}

	scope := prefix.Scope{
		DatasetID:     prefix.ID16(datasetID),
		VaultID:       prefix.ID16(vcRes.VaultID),
		IncarnationID: prefix.ID16(vcRes.IncarnationID),
	}
	badJobKey := prefix.WorkJobKey(scope, prefix.ID16(idSoft), 1, prefix.Hash32(spaceA), 1)
	badJobVal := encodeRawOversizedWorkJobForTest(t, codec.WorkJob{
		Stage:       1,
		SpaceID:     spaceA,
		EngramID:    idSoft,
		InputRev:    1,
		ClaimToken:  oversized,
		ProviderGen: 1,
		LeaderTerm:  1,
	})
	badDSKey := prefix.DigestStateKey(scope, prefix.ID16(idSoft), 1, prefix.Hash32(spaceA))
	badDSVal := encodeRawOversizedDigestStateForTest(t, codec.DigestState{
		Stage:            1,
		InputRev:         1,
		Status:           1,
		FencedClaimToken: oversized,
	})

	if _, err := codec.DecodeWorkJob(badJobVal); !errors.Is(err, codec.ErrPayloadTooLarge) {
		t.Fatalf("DecodeWorkJob >MaxClaimTokenBytes must fail ErrPayloadTooLarge, got %v", err)
	}
	if _, err := codec.DecodeDigestState(badDSVal); !errors.Is(err, codec.ErrPayloadTooLarge) {
		t.Fatalf("DecodeDigestState >MaxClaimTokenBytes must fail ErrPayloadTooLarge, got %v", err)
	}
	if err := codec.ValidateKeyAndEnvelope(badJobKey, badJobVal); !errors.Is(err, codec.ErrPayloadTooLarge) {
		t.Fatalf("ValidateKeyAndEnvelope WorkJob >MaxClaimTokenBytes must fail ErrPayloadTooLarge, got %v", err)
	}
	if err := codec.ValidateKeyAndEnvelope(badDSKey, badDSVal); !errors.Is(err, codec.ErrPayloadTooLarge) {
		t.Fatalf("ValidateKeyAndEnvelope DigestState >MaxClaimTokenBytes must fail ErrPayloadTooLarge, got %v", err)
	}

	peer, _ := policy.IssuePeerGrant("node-1", 1, historyID, clock.MonotonicNano()+int64(time.Hour))
	for seq := uint64(1); seq <= 4; seq++ {
		entry, ok, err := leader.ReplicationEntry(seq)
		if err != nil || !ok {
			t.Fatalf("leader ReplicationEntry(%d): ok=%v err=%v", seq, ok, err)
		}
		if _, err := follower.Apply(ctx, peer, entry); err != nil {
			t.Fatalf("follower Apply(%d): %v", seq, err)
		}
	}
	meta, err := leader.ReplicationMeta()
	if err != nil {
		t.Fatal(err)
	}
	for _, badOp := range []struct {
		name string
		key  []byte
		val  []byte
	}{
		{name: "work_job", key: badJobKey, val: badJobVal},
		{name: "digest_state", key: badDSKey, val: badDSVal},
	} {
		badEntry := codec.ReplicationEntry{
			Seq:         meta.HeadSeq + 1,
			Term:        1,
			HistoryID:   historyID,
			TimestampNs: clock.NowUnixNano(),
			PrevDigest:  meta.HeadDigest,
			Ops: []codec.ReplicationOp{
				{Kind: codec.ReplOpSet, Key: badOp.key, Value: badOp.val},
			},
		}
		badEntry.EntryDigest = badEntry.ComputeEntryDigest()
		if _, err := follower.Apply(ctx, peer, badEntry); !errors.Is(err, codec.ErrPayloadTooLarge) {
			t.Fatalf("follower Apply with oversized %s ClaimToken must fail ErrPayloadTooLarge, got %v", badOp.name, err)
		}
	}

	snapGood, err := leader.ExportSnapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer snapGood.Close()
	mSnap := snapGood.Manifest()
	rowsSnap := readSnapshotRows(t, snapGood)
	proofsSnap := readSnapshotProofs(t, snapGood)
	for _, badRow := range []struct {
		name string
		kv   KV
	}{
		{name: "bad-job-tok", kv: KV{Key: badJobKey, Value: badJobVal}},
		{name: "bad-ds-tok", kv: KV{Key: badDSKey, Value: badDSVal}},
	} {
		rowsBad := append(append([]KV(nil), rowsSnap...), badRow.kv)
		sort.Slice(rowsBad, func(i, j int) bool {
			return bytes.Compare(rowsBad[i].Key, rowsBad[j].Key) < 0
		})
		mBadRow, err := buildTestSnapshotManifest(datasetID, historyID, mSnap.Term, mSnap.LeaderID, mSnap.Position, proofsSnap, rowsBad, auth)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := StageSnapshot(ctx, mBadRow, NewSliceSnapshotIterator(rowsBad), NewSliceProofIterator(proofsSnap), auth, vfs.NewMem(), badRow.name); !errors.Is(err, codec.ErrPayloadTooLarge) {
			t.Fatalf("StageSnapshot with oversized %s ClaimToken must fail ErrPayloadTooLarge, got %v", badRow.name, err)
		}
	}

	setupMaxDualTokens := func(id [16]byte) {
		claim1, err := PrepareClaimEnrichment(ClaimEnrichmentInput{
			ID:               id,
			Stage:            1,
			SpaceID:          spaceA,
			ExpectedInputRev: &rev1,
			ClaimToken:       maxTok1,
			ProviderGen:      1,
			ExpectedTerm:     1,
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := leader.Submit(ctx, full, claim1); err != nil {
			t.Fatalf("claim gen 1 at MaxClaimTokenBytes failed: %v", err)
		}
		s1 := "applied-at-limit"
		apply1, err := PrepareApplyEnrichment(EnrichmentInput{
			ID:               id,
			Stage:            1,
			SpaceID:          spaceA,
			IsWorker:         true,
			ClaimToken:       maxTok1,
			ExpectedInputRev: &rev1,
			ProviderGen:      1,
			ExpectedTerm:     1,
			Summary:          &s1,
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := leader.Submit(ctx, full, apply1); err != nil {
			t.Fatalf("apply gen 1 at MaxClaimTokenBytes failed: %v", err)
		}
		claim2, err := PrepareClaimEnrichment(ClaimEnrichmentInput{
			ID:               id,
			Stage:            1,
			SpaceID:          spaceA,
			ExpectedInputRev: &rev1,
			ClaimToken:       maxTok2,
			ProviderGen:      2,
			ExpectedTerm:     1,
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := leader.Submit(ctx, full, claim2); err != nil {
			t.Fatalf("claim gen 2 at MaxClaimTokenBytes failed: %v", err)
		}
	}

	setupMaxDualTokens(idSoft)
	pSD, _ := PrepareSoftDelete(idSoft, nil)
	if _, err := leader.Submit(ctx, full, pSD); err != nil {
		t.Fatalf("SoftDelete with dual maximal claim tokens must succeed, got %v", err)
	}

	setupMaxDualTokens(idManual)
	manualSum := "manual-update"
	pManual, err := PrepareApplyEnrichment(EnrichmentInput{
		ID:       idManual,
		Stage:    1,
		SpaceID:  spaceB,
		IsWorker: false,
		Summary:  &manualSum,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := leader.Submit(ctx, full, pManual); err != nil {
		t.Fatalf("manual ApplyEnrichment retiring maximal claim token must succeed, got %v", err)
	}
	replayTok1, _ := PrepareClaimEnrichment(ClaimEnrichmentInput{
		ID:               idManual,
		Stage:            1,
		SpaceID:          spaceA,
		ExpectedInputRev: &rev1,
		ClaimToken:       maxTok1,
		ProviderGen:      1,
		ExpectedTerm:     1,
	})
	if _, err := leader.Submit(ctx, full, replayTok1); !errors.Is(err, ErrConflict) {
		t.Fatalf("replaying maximal gen 1 token must fail ErrConflict, got %v", err)
	}
	replayTok2, _ := PrepareClaimEnrichment(ClaimEnrichmentInput{
		ID:               idManual,
		Stage:            1,
		SpaceID:          spaceA,
		ExpectedInputRev: &rev1,
		ClaimToken:       maxTok2,
		ProviderGen:      2,
		ExpectedTerm:     1,
	})
	if _, err := leader.Submit(ctx, full, replayTok2); !errors.Is(err, ErrConflict) {
		t.Fatalf("replaying retired maximal gen 2 token must fail ErrConflict, got %v", err)
	}

	setupMaxDualTokens(idEvolve)
	pEv, err := PrepareEvolve(EvolveInput{
		TargetID:   idEvolve,
		NewConcept: "evolved-at-limit",
		NewContent: "new body",
		Reason:     "retire predecessor",
	}, clock)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := leader.Submit(ctx, full, pEv); err != nil {
		t.Fatalf("Evolve lineage retirement with dual maximal claim tokens must succeed, got %v", err)
	}

	dsCheck, err := codec.EncodeDigestState(codec.DigestState{
		Stage:             1,
		InputRev:          1,
		StageRev:          1,
		Status:            1,
		ProviderGen:       1,
		ClaimToken:        maxTok1,
		LeaderTerm:        1,
		FencedInputRev:    1,
		FencedProviderGen: 2,
		FencedLeaderTerm:  1,
		FencedClaimToken:  maxTok2,
	})
	if err != nil {
		t.Fatal(err)
	}
	if totalRow := len(badDSKey) + len(dsCheck); totalRow >= codec.MaxSingleRowBytes/100 {
		t.Fatalf("combined dual maximal DigestState row unexpectedly large: %d bytes (limit %d)", totalRow, codec.MaxSingleRowBytes)
	}
}

func TestR6_P2_4_CanceledInstallSubstringsDoNotPinLargeBuffers(t *testing.T) {
	ctx := context.Background()
	auth := testSnapshotAuth(t)
	clock, historyID, datasetID, leader, follower := openClusterPairR3(t, "r6-p24", auth)

	admin, _ := policy.IssueGrant(policy.GrantSpec{Principal: "admin", Mode: policy.ModeAdmin, DatasetID: datasetID, OpClass: policy.OpAdmin})
	pv, _ := PrepareCreateVault("substr-pin", clock)
	vc, err := leader.Submit(ctx, admin, pv)
	if err != nil {
		t.Fatal(err)
	}
	vcRes := vc.Result.(CreateVaultResult)
	full, _ := policy.IssueGrant(policy.GrantSpec{Principal: "u", Mode: policy.ModeFull, DatasetID: datasetID, VaultID: vcRes.VaultID, Incarnation: vcRes.IncarnationID, OpClass: policy.OpMutate})
	pm, _ := PrepareRemember(RememberInput{Concept: "m1", Content: "body"}, clock)
	if _, err := leader.Submit(ctx, full, pm); err != nil {
		t.Fatal(err)
	}

	snap, err := leader.ExportSnapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()

	writerPaused := make(chan struct{})
	releaseWriter := make(chan struct{})
	var pauseOnce sync.Once
	pauseDone := make(chan error, 1)
	go func() {
		pauseDone <- follower.UpdateRole(ctx, RoleFence{
			Role:              RoleFollower,
			LeaderID:          "node-1",
			Term:              1,
			HistoryID:         historyID,
			LeaseValidUntilNs: clock.MonotonicNano() + 2*int64(time.Hour),
			LeaseCheck: func(int64) bool {
				pauseOnce.Do(func() {
					close(writerPaused)
					<-releaseWriter
				})
				return true
			},
		})
	}()

	select {
	case <-writerPaused:
	case <-time.After(5 * time.Second):
		close(releaseWriter)
		t.Fatalf("timed out waiting for writer pause")
	}

	runtime.GC()
	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)

	const padBytes = 15 * 1024 * 1024
	for i := 0; i < 5; i++ {
		buf := make([]byte, 7+padBytes)
		copy(buf, fmt.Sprintf("node-1%d", i))
		for j := 7; j < len(buf); j += 4096 {
			buf[j] = byte('a' + i)
		}
		big := string(buf)
		subPeerID := big[:6]
		peer, err := policy.IssuePeerGrant(subPeerID, 1, historyID, clock.MonotonicNano()+int64(time.Hour))
		if err != nil {
			close(releaseWriter)
			t.Fatal(err)
		}
		if unsafe.StringData(peer.PeerID()) == unsafe.StringData(big) {
			close(releaseWriter)
			t.Fatalf("IssuePeerGrant retained backing pointer of 15 MiB string on iteration %d", i)
		}

		follower.queue.mu.Lock()
		prevSys := len(follower.queue.systemQueue)
		follower.queue.mu.Unlock()

		callCtx, callCancel := context.WithCancel(ctx)
		errCh := make(chan error, 1)
		go func() {
			errCh <- follower.InstallSnapshot(callCtx, peer, snap)
		}()

		deadline := time.Now().Add(5 * time.Second)
		for {
			follower.queue.mu.Lock()
			curSys := len(follower.queue.systemQueue)
			follower.queue.mu.Unlock()
			if curSys > prevSys {
				break
			}
			if time.Now().After(deadline) {
				callCancel()
				close(releaseWriter)
				t.Fatalf("timed out waiting for begin envelope %d", i)
			}
			time.Sleep(time.Millisecond)
		}
		callCancel()
		if err := <-errCh; !errors.Is(err, context.Canceled) {
			close(releaseWriter)
			t.Fatalf("install %d expected context.Canceled, got %v", i, err)
		}
	}

	follower.queue.mu.Lock()
	queuedBytes := follower.queue.curBytes
	follower.queue.mu.Unlock()

	runtime.GC()
	runtime.GC()
	var after runtime.MemStats
	runtime.ReadMemStats(&after)

	var heapGrowth int64
	if after.HeapAlloc > before.HeapAlloc {
		heapGrowth = int64(after.HeapAlloc - before.HeapAlloc)
	}

	close(releaseWriter)
	if err := <-pauseDone; err != nil {
		t.Fatalf("pause UpdateRole failed: %v", err)
	}

	if queuedBytes > 64*1024 {
		t.Fatalf("expected small queued bytes for 5 canceled begins, got %d", queuedBytes)
	}
	if heapGrowth > 16*1024*1024 {
		t.Fatalf("5 canceled installs with 6-byte peer substrings grew live heap by %d bytes (expected tiny growth well below QueueMaxBytes %d)", heapGrowth, DefaultQueueMaxBytes)
	}

	makeSlice := func(prefixStr string) (string, string) {
		b := make([]byte, len(prefixStr)+4096)
		copy(b, prefixStr)
		for i := len(prefixStr); i < len(b); i++ {
			b[i] = 'q'
		}
		big := string(b)
		return big, big[:len(prefixStr)]
	}

	bigInitLeader, subInitLeader := makeSlice("init-1")
	initStore, err := Open(Options{
		Path:             "r6-p24-init-clone",
		FS:               vfs.NewMem(),
		Clock:            clock,
		DatasetID:        datasetID,
		HistoryID:        historyID,
		SnapshotAuth:     auth,
		GroupCommitDelay: -1,
		InitialRole: RoleFence{
			Role:              RoleFollower,
			LeaderID:          subInitLeader,
			Term:              1,
			HistoryID:         historyID,
			LeaseValidUntilNs: clock.MonotonicNano() + int64(time.Hour),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer initStore.Close()
	if unsafe.StringData(initStore.roleFence.LeaderID) == unsafe.StringData(bigInitLeader) {
		t.Fatalf("Open(InitialRole) retained caller backing string for LeaderID")
	}

	bigConcept, subConcept := makeSlice("conc")
	bigTag, subTag := makeSlice("tag1")
	bigOwner, subOwner := makeSlice("own1")
	pRem, err := PrepareRemember(RememberInput{
		Concept:    subConcept,
		Content:    "body",
		Tags:       []string{subTag},
		ViewPolicy: &lineage.ViewPolicy{NowNs: clock.NowUnixNano(), CallerOwner: subOwner},
	}, clock)
	if err != nil {
		t.Fatal(err)
	}
	ownedRem := pRem.cloneOwned().(*PreparedRemember)
	if unsafe.StringData(ownedRem.concept) == unsafe.StringData(bigConcept) {
		t.Fatalf("PreparedRemember.cloneOwned aliased concept backing string")
	}
	if unsafe.StringData(ownedRem.tags[0]) == unsafe.StringData(bigTag) {
		t.Fatalf("PreparedRemember.cloneOwned aliased tag backing string")
	}
	if unsafe.StringData(ownedRem.viewPolicy.callerOwner) == unsafe.StringData(bigOwner) {
		t.Fatalf("PreparedRemember.cloneOwned aliased callerOwner backing string")
	}

	peerGood, _ := policy.IssuePeerGrant("node-1", 1, historyID, clock.MonotonicNano()+2*int64(time.Hour))
	if err := follower.UpdateRole(ctx, RoleFence{
		Role:              RoleFollower,
		LeaderID:          "node-1",
		Term:              1,
		HistoryID:         historyID,
		LeaseValidUntilNs: clock.MonotonicNano() + 2*int64(time.Hour),
	}); err != nil {
		t.Fatal(err)
	}
	if err := follower.InstallSnapshot(ctx, peerGood, snap); err != nil {
		t.Fatalf("InstallSnapshot after canceled substring begins failed: %v", err)
	}
}
