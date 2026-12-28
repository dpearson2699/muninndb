package storage

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"unsafe"

	"github.com/cockroachdb/pebble"
	"github.com/scrypster/muninndb/internal/v2/codec"
	"github.com/scrypster/muninndb/internal/v2/policy"
	"github.com/scrypster/muninndb/internal/v2/prefix"
	"github.com/scrypster/muninndb/internal/v2/work"
)

type snapshotRoot struct {
	snap              *pebble.Snapshot
	cacheGen          uint64
	datasetID         [16]byte
	seq               uint64
	policyRev         uint64
	spaceRev          uint64
	vaultIncarnations map[[16]byte][16]byte
	vaultNames        map[string][16]byte
	retiredPages      map[retiredPageKey]codec.RetiredBitmapPage
	refs              int64
}

type Store struct {
	db            *pebble.DB
	customFS      bool
	clock         policy.Clock
	tracker       *work.Tracker
	datasetID     [16]byte
	historyID     [16]byte
	grantVerifier GrantVerifier
	bodyCache     *bodyCache
	queue         *admissionQueue

	pubMu            sync.Mutex
	currentRoot      *snapshotRoot
	activeRoots      int64
	dbCloseRequested bool
	dbClosing        bool
	dbClosedCh       chan struct{}
	dbCloseErr       error

	fenced   atomic.Bool
	fatalErr atomic.Pointer[error]
	closed   atomic.Bool

	roleFence     RoleFence
	replMeta      codec.ReplicationMeta
	cacheGen      uint64
	vecSeqCounter atomic.Uint64
	snapStageSeq  atomic.Uint64

	writerCancel context.CancelFunc
	writerDone   chan struct{}
}

func Open(opts Options) (*Store, error) {
	if opts.Clock == nil {
		return nil, ErrInvalidRequest
	}
	var zeroID [16]byte
	datasetID := opts.DatasetID
	if datasetID == zeroID {
		datasetID = NewULIDAt(opts.Clock.NowUnixNano())
	}
	historyID := opts.HistoryID
	if historyID == zeroID {
		historyID = NewULIDAt(opts.Clock.NowUnixNano())
	}

	fenceState := &storeFenceSink{}
	pebbleOpts := &pebble.Options{
		Logger: fenceState,
		EventListener: &pebble.EventListener{
			BackgroundError: func(err error) {
				fenceState.record(err)
			},
		},
	}
	if opts.FS != nil {
		pebbleOpts.FS = opts.FS
	}
	path := opts.Path
	if path == "" {
		path = "pebble-v2"
	}
	db, err := pebble.Open(path, pebbleOpts)
	if err != nil {
		return nil, err
	}

	rootRec, err := loadOrInitNodeRoot(db, datasetID, historyID)
	if err != nil {
		_ = db.Close()
		if fErr := fenceState.err(); fErr != nil {
			return nil, joinFenceErr(err, fErr)
		}
		return nil, err
	}
	if fErr := fenceState.err(); fErr != nil {
		_ = db.Close()
		return nil, errors.Join(ErrStoreFenced, fErr)
	}
	replMeta, err := loadReplicationMeta(db)
	if err != nil {
		_ = db.Close()
		return nil, err
	}

	role, nextMeta, _, err := applyRoleTransition(
		db,
		opts.Clock,
		rootRec.HistoryID,
		RoleUnknown,
		replMeta,
		opts.InitialRole,
		true,
		fenceState.err,
	)
	if err != nil {
		_ = db.Close()
		return nil, err
	}
	replMeta = nextMeta

	snap := db.NewSnapshot()
	incarnations, names, err := scanVaultRegistrations(snap, rootRec.ActiveDataset)
	if err != nil {
		_ = snap.Close()
		_ = db.Close()
		return nil, err
	}
	retiredPages, err := scanRetiredBitmapPagesForVaults(snap, rootRec.ActiveDataset, incarnations)
	if err != nil {
		_ = snap.Close()
		_ = db.Close()
		return nil, err
	}
	maxVecSeq, err := scanMaxVectorSeqForVaults(snap, rootRec.ActiveDataset, incarnations)
	if err != nil {
		_ = snap.Close()
		_ = db.Close()
		return nil, err
	}

	tracker := opts.WorkTracker
	if tracker == nil {
		tracker = work.NewTracker()
	}

	writerCtx, writerCancel := context.WithCancel(context.Background())
	s := &Store{
		db:            db,
		customFS:      opts.FS != nil,
		clock:         opts.Clock,
		tracker:       tracker,
		datasetID:     rootRec.ActiveDataset,
		historyID:     rootRec.HistoryID,
		grantVerifier: opts.GrantVerifier,
		bodyCache:     newBodyCache(opts.BodyCacheCapacity),
		queue:         newAdmissionQueue(opts),
		currentRoot: &snapshotRoot{
			snap:              snap,
			cacheGen:          1,
			datasetID:         rootRec.ActiveDataset,
			seq:               rootRec.ActiveSeq,
			vaultIncarnations: incarnations,
			vaultNames:        names,
			retiredPages:      retiredPages,
			refs:              1,
		},
		activeRoots:  1,
		dbClosedCh:   make(chan struct{}),
		roleFence:    role,
		replMeta:     replMeta,
		cacheGen:     1,
		writerCancel: writerCancel,
		writerDone:   make(chan struct{}),
	}
	s.vecSeqCounter.Store(maxVecSeq)
	fenceState.attach(s)
	if s.fenced.Load() {
		_ = snap.Close()
		_ = db.Close()
		return nil, s.fencedError()
	}

	go s.writerLoop(writerCtx)
	return s, nil
}

func (s *Store) Close() error {
	if !s.closed.CompareAndSwap(false, true) {
		return nil
	}
	s.queue.Close()
	<-s.writerDone
	s.writerCancel()

	var shouldCloseSnap *pebble.Snapshot
	var shouldCloseDB bool

	s.pubMu.Lock()
	root := s.currentRoot
	s.currentRoot = nil
	s.dbCloseRequested = true
	if root != nil {
		root.refs--
		if root.refs == 0 {
			shouldCloseSnap = root.snap
		}
	}
	if shouldCloseSnap == nil && s.activeRoots == 0 && !s.dbClosing {
		s.dbClosing = true
		shouldCloseDB = true
	}
	s.pubMu.Unlock()

	if shouldCloseSnap != nil {
		return s.closeSnapshotAndRelease(shouldCloseSnap)
	}
	if shouldCloseDB {
		err := s.db.Close()
		s.dbCloseErr = err
		close(s.dbClosedCh)
		return err
	}
	return nil
}

func (s *Store) WaitDBClosed(ctx context.Context) error {
	select {
	case <-s.dbClosedCh:
		return s.dbCloseErr
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *Store) DatasetID() [16]byte {
	s.pubMu.Lock()
	defer s.pubMu.Unlock()
	if s.currentRoot != nil {
		return s.currentRoot.datasetID
	}
	return s.datasetID
}
func (s *Store) HistoryID() [16]byte        { return s.historyID }
func (s *Store) WorkTracker() *work.Tracker { return s.tracker }
func (s *Store) Fenced() bool               { return s.fenced.Load() }

func (s *Store) LookupVault(name string) (vaultID [16]byte, incarnationID [16]byte, found bool) {
	s.pubMu.Lock()
	root := s.currentRoot
	if root != nil {
		if vid, ok := root.vaultNames[name]; ok {
			vaultID = vid
			incarnationID = root.vaultIncarnations[vid]
			found = true
		}
	}
	s.pubMu.Unlock()
	return vaultID, incarnationID, found
}

func (s *Store) Pin(ctx context.Context, g policy.Grant) (View, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s.closed.Load() {
		return nil, ErrStoreClosed
	}
	if s.fenced.Load() {
		return nil, ErrStoreFenced
	}
	nowNs := s.clock.NowUnixNano()
	if err := g.Allows(policy.OpRead, nowNs); err != nil {
		return nil, err
	}
	if s.grantVerifier != nil {
		if err := s.grantVerifier(g, nowNs); err != nil {
			return nil, err
		}
	}
	root := s.pinCurrentRoot()
	if root == nil {
		return nil, ErrStoreClosed
	}
	if g.DatasetID() != root.datasetID {
		_ = s.releaseRoot(root)
		return nil, policy.ErrPermissionDenied
	}
	incID, ok := root.vaultIncarnations[g.VaultID()]
	if !ok {
		_ = s.releaseRoot(root)
		return nil, ErrVaultNotFound
	}
	var zeroID [16]byte
	if g.Incarnation() == zeroID || g.Incarnation() != incID {
		_ = s.releaseRoot(root)
		return nil, ErrIncarnationMismatch
	}
	return &pinnedView{
		store: s,
		root:  root,
		grant: g,
		scope: prefix.Scope{
			DatasetID:     root.datasetID,
			VaultID:       g.VaultID(),
			IncarnationID: incID,
		},
	}, nil
}

func (s *Store) Submit(ctx context.Context, g policy.Grant, req Prepared) (Commit, error) {
	if req == nil {
		return Commit{}, ErrInvalidRequest
	}
	if err := ctx.Err(); err != nil {
		return Commit{}, err
	}
	if s.closed.Load() {
		return Commit{}, ErrStoreClosed
	}
	if s.fenced.Load() {
		return Commit{}, ErrStoreFenced
	}
	nowNs := s.clock.NowUnixNano()
	if err := checkCommandGrant(g, req, nowNs); err != nil {
		return Commit{}, err
	}
	if g.DatasetID() != s.DatasetID() {
		return Commit{}, policy.ErrPermissionDenied
	}
	var zeroID [16]byte
	if req.preparedKind() != cmdCreateVault && g.Incarnation() == zeroID {
		return Commit{}, ErrIncarnationMismatch
	}

	envBytes := addSaturatingBytes(int64(unsafe.Sizeof(writeEnvelope{})), req.estimatedBytes())
	envBytes = addSaturatingBytes(envBytes, int64(len(g.Principal())))

	ticket := s.tracker.Admit()
	env := &writeEnvelope{
		kind:     envClientCommand,
		vaultID:  g.VaultID(),
		priority: req.priority(),
		bytes:    envBytes,
		grant:    g,
		prepared: req,
		ticket:   ticket,
		done:     make(chan envelopeResult, 1),
	}
	if err := s.queue.Enqueue(env); err != nil {
		_ = s.tracker.Complete(ticket)
		return Commit{}, err
	}

	select {
	case res := <-env.done:
		return res.commit, res.err
	case <-ctx.Done():
		return Commit{}, ctx.Err()
	}
}

func (s *Store) UpdateRole(ctx context.Context, fence RoleFence) error {
	if s.closed.Load() {
		return ErrStoreClosed
	}
	if s.fenced.Load() {
		return ErrStoreFenced
	}
	envBytes := addSaturatingBytes(int64(unsafe.Sizeof(writeEnvelope{})), int64(len(fence.LeaderID)))
	env := &writeEnvelope{
		kind:      envUpdateRole,
		roleFence: fence,
		bytes:     envBytes,
		done:      make(chan envelopeResult, 1),
	}
	if err := s.queue.Enqueue(env); err != nil {
		return err
	}
	select {
	case res := <-env.done:
		return res.err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *Store) Apply(ctx context.Context, peer policy.PeerGrant, entry codec.ReplicationEntry) (ReplicationPosition, error) {
	if !peer.Valid() {
		return ReplicationPosition{}, policy.ErrInvalidPeerGrant
	}
	if s.closed.Load() {
		return ReplicationPosition{}, ErrStoreClosed
	}
	if s.fenced.Load() {
		return ReplicationPosition{}, ErrStoreFenced
	}
	envBytes := addSaturatingBytes(int64(unsafe.Sizeof(writeEnvelope{})), estimateReplicationBytes(entry))
	envBytes = addSaturatingBytes(envBytes, int64(len(peer.PeerID())))
	env := &writeEnvelope{
		kind:      envReplicaApply,
		peerGrant: peer,
		replEntry: entry,
		bytes:     envBytes,
		done:      make(chan envelopeResult, 1),
	}
	if err := s.queue.Enqueue(env); err != nil {
		return ReplicationPosition{}, err
	}
	select {
	case res := <-env.done:
		return res.pos, res.err
	case <-ctx.Done():
		return ReplicationPosition{}, ctx.Err()
	}
}

func (s *Store) InstallSnapshot(ctx context.Context, peer policy.PeerGrant, snap *VerifiedSnapshot) error {
	if !peer.Valid() {
		return policy.ErrInvalidPeerGrant
	}
	if s.closed.Load() {
		return ErrStoreClosed
	}
	if s.fenced.Load() {
		return ErrStoreFenced
	}
	if snap == nil || !snap.verified {
		return ErrReplicationDigest
	}
	envBytes := addSaturatingBytes(int64(unsafe.Sizeof(writeEnvelope{})), estimateSnapshotHandleBytes(snap))
	envBytes = addSaturatingBytes(envBytes, int64(len(peer.PeerID())))
	env := &writeEnvelope{
		kind:      envInstallSnap,
		peerGrant: peer,
		snapshot:  snap,
		bytes:     envBytes,
		done:      make(chan envelopeResult, 1),
	}
	if err := s.queue.Enqueue(env); err != nil {
		return err
	}
	select {
	case res := <-env.done:
		return res.err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *Store) InstallRecoverySnapshot(ctx context.Context, peer policy.PeerGrant, recovery policy.RecoveryGrant, snap *VerifiedSnapshot) error {
	if !peer.Valid() {
		return policy.ErrInvalidPeerGrant
	}
	if !recovery.Valid() {
		return policy.ErrInvalidRecoveryGrant
	}
	if s.closed.Load() {
		return ErrStoreClosed
	}
	if s.fenced.Load() {
		return ErrStoreFenced
	}
	if snap == nil || !snap.verified {
		return ErrReplicationDigest
	}
	envBytes := addSaturatingBytes(int64(unsafe.Sizeof(writeEnvelope{})), estimateSnapshotHandleBytes(snap))
	envBytes = addSaturatingBytes(envBytes, int64(len(peer.PeerID())))
	envBytes = addSaturatingBytes(envBytes, int64(len(recovery.Operator())))
	env := &writeEnvelope{
		kind:          envInstallRecoverySnap,
		peerGrant:     peer,
		recoveryGrant: recovery,
		snapshot:      snap,
		bytes:         envBytes,
		done:          make(chan envelopeResult, 1),
	}
	if err := s.queue.Enqueue(env); err != nil {
		return err
	}
	select {
	case res := <-env.done:
		return res.err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *Store) ReplicationEntry(seq uint64) (codec.ReplicationEntry, bool, error) {
	root := s.pinCurrentRoot()
	if root == nil {
		return codec.ReplicationEntry{}, false, ErrStoreClosed
	}
	defer s.releaseRoot(root)
	raw, closer, err := root.snap.Get(prefix.ReplicationEntryKey(seq))
	if errors.Is(err, pebble.ErrNotFound) {
		return codec.ReplicationEntry{}, false, nil
	}
	if err != nil {
		return codec.ReplicationEntry{}, false, err
	}
	entry, err := codec.DecodeReplicationEntry(raw)
	closer.Close()
	return entry, err == nil, err
}

func (s *Store) ReplicationMeta() (codec.ReplicationMeta, error) {
	root := s.pinCurrentRoot()
	if root == nil {
		return codec.ReplicationMeta{}, ErrStoreClosed
	}
	defer s.releaseRoot(root)
	return loadReplicationMetaReader(root.snap)
}

func (s *Store) ExportSnapshot(ctx context.Context) (*VerifiedSnapshot, error) {
	root := s.pinCurrentRoot()
	if root == nil {
		return nil, ErrStoreClosed
	}
	defer s.releaseRoot(root)

	meta, err := loadReplicationMetaReader(root.snap)
	if err != nil {
		return nil, err
	}
	headSeq, headDigest := durableHeadPosition(meta)

	fs, path, f, err := s.stageExportFile()
	if err != nil {
		return nil, err
	}
	cleanupFile := func() {
		_ = f.Close()
		_ = fs.Remove(path)
	}

	bw := bufio.NewWriterSize(f, snapshotBufferBytes)
	if _, err := bw.Write(snapshotStageMagic[:]); err != nil {
		cleanupFile()
		return nil, err
	}

	it, err := root.snap.NewIter(nil)
	if err != nil {
		cleanupFile()
		return nil, err
	}

	kvHasher := sha256.New()
	var entryCount uint64
	var totalBytes uint64
	var lenBuf [8]byte

	for it.First(); it.Valid(); it.Next() {
		if err := ctx.Err(); err != nil {
			_ = it.Close()
			cleanupFile()
			return nil, err
		}
		k := it.Key()
		if !prefix.ReplicatedKey(k) {
			continue
		}
		val := it.Value()
		if int64(len(k))+int64(len(val)) > DefaultMaxSingleCommandBytes {
			_ = it.Close()
			cleanupFile()
			return nil, ErrTooLarge
		}
		writeKVToHash(kvHasher, k, val)
		binary.BigEndian.PutUint32(lenBuf[0:4], uint32(len(k)))
		binary.BigEndian.PutUint32(lenBuf[4:8], uint32(len(val)))
		if _, err := bw.Write(lenBuf[:]); err != nil {
			_ = it.Close()
			cleanupFile()
			return nil, err
		}
		if _, err := bw.Write(k); err != nil {
			_ = it.Close()
			cleanupFile()
			return nil, err
		}
		if _, err := bw.Write(val); err != nil {
			_ = it.Close()
			cleanupFile()
			return nil, err
		}
		entryCount++
		totalBytes += uint64(len(k)) + uint64(len(val))
	}
	iterErr := it.Error()
	closeErr := it.Close()
	if iterErr != nil {
		cleanupFile()
		return nil, iterErr
	}
	if closeErr != nil {
		cleanupFile()
		return nil, closeErr
	}

	var kvSum [32]byte
	kvHasher.Sum(kvSum[:0])

	binary.BigEndian.PutUint32(lenBuf[0:4], snapshotStageFooter)
	if _, err := bw.Write(lenBuf[0:4]); err != nil {
		cleanupFile()
		return nil, err
	}
	if _, err := bw.Write(kvSum[:]); err != nil {
		cleanupFile()
		return nil, err
	}
	if err := bw.Flush(); err != nil {
		cleanupFile()
		return nil, err
	}
	if err := f.Sync(); err != nil {
		cleanupFile()
		return nil, err
	}
	if err := f.Close(); err != nil {
		_ = fs.Remove(path)
		return nil, err
	}

	proofs, err := collectSnapshotProofs(root.snap, meta)
	if err != nil {
		_ = fs.Remove(path)
		return nil, err
	}
	pos := ReplicationPosition{
		Seq:    headSeq,
		Digest: headDigest,
	}
	manifest := SnapshotManifest{
		DatasetID:     root.datasetID,
		HistoryID:     s.historyID,
		Position:      pos,
		PrefixProofs:  proofs,
		EntryCount:    entryCount,
		TotalBytes:    totalBytes,
		ContentDigest: computeSnapshotContentDigest(root.datasetID, s.historyID, pos, entryCount, totalBytes, kvSum),
	}
	manifest.ManifestDigest = manifest.ComputeManifestDigest()
	return &VerifiedSnapshot{
		verified: true,
		manifest: manifest,
		fs:       fs,
		path:     path,
		cleanup:  true,
	}, nil
}

func (s *Store) SetReplicationHalt(ctx context.Context, halt codec.ReplHalt) error {
	if s.closed.Load() {
		return ErrStoreClosed
	}
	if s.fenced.Load() {
		return ErrStoreFenced
	}
	haltBytes := int64(unsafe.Sizeof(writeEnvelope{}))
	haltBytes = addSaturatingBytes(haltBytes, int64(len(halt.Reason)))
	haltBytes = addSaturatingBytes(haltBytes, int64(len(halt.PositionKind)))
	haltBytes = addSaturatingBytes(haltBytes, int64(len(halt.LeaderID)))
	env := &writeEnvelope{
		kind:     envSetHalt,
		replHalt: halt,
		bytes:    haltBytes,
		done:     make(chan envelopeResult, 1),
	}
	if err := s.queue.Enqueue(env); err != nil {
		return err
	}
	select {
	case res := <-env.done:
		return res.err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *Store) writerLoop(ctx context.Context) {
	defer close(s.writerDone)
	for {
		batch, ok := s.queue.PopBatch(ctx)
		if !ok {
			s.queue.DrainRemaining(ErrStoreClosed)
			return
		}
		if s.fenced.Load() {
			for _, env := range batch {
				if env.ticket != 0 {
					_ = s.tracker.Complete(env.ticket)
				}
				env.done <- envelopeResult{err: ErrStoreFenced}
			}
			continue
		}
		if len(batch) == 1 && batch[0].kind != envClientCommand {
			s.handleSystemEnvelope(batch[0])
			continue
		}
		s.handleClientBatch(batch)
	}
}

func (s *Store) handleSystemEnvelope(env *writeEnvelope) {
	switch env.kind {
	case envUpdateRole:
		err := s.updateRole(env.roleFence)
		env.done <- envelopeResult{err: err}
	case envReplicaApply:
		pos, err := s.applyReplicaEntry(env.peerGrant, env.replEntry)
		env.done <- envelopeResult{pos: pos, err: err}
	case envInstallSnap:
		err := s.installVerifiedSnapshot(env.peerGrant, policy.RecoveryGrant{}, false, env.snapshot)
		env.done <- envelopeResult{err: err}
	case envInstallRecoverySnap:
		err := s.installVerifiedSnapshot(env.peerGrant, env.recoveryGrant, true, env.snapshot)
		env.done <- envelopeResult{err: err}
	case envSetHalt:
		err := s.persistReplicationHalt(env.replHalt)
		env.done <- envelopeResult{err: err}
	}
}

func (s *Store) persistReplicationHalt(halt codec.ReplHalt) error {
	if halt.RecordedAtNs == 0 {
		halt.RecordedAtNs = s.clock.NowUnixNano()
	}
	enc, err := codec.EncodeReplHalt(halt)
	if err != nil {
		return err
	}
	if err := s.db.Set(prefix.ReplicationHaltKey(), enc, pebble.Sync); err != nil || s.fenced.Load() {
		s.recordFatal(err)
		return s.fencedError()
	}
	return nil
}

func durableHeadPosition(meta codec.ReplicationMeta) (uint64, [32]byte) {
	if meta.AppliedSeq > meta.HeadSeq {
		return meta.AppliedSeq, meta.AppliedDigest
	}
	return meta.HeadSeq, meta.HeadDigest
}

func applyRoleTransition(
	db *pebble.DB,
	clock policy.Clock,
	historyID [16]byte,
	currentRole RoleKind,
	replMeta codec.ReplicationMeta,
	fence RoleFence,
	isOpen bool,
	fenceErr func() error,
) (RoleFence, codec.ReplicationMeta, bool, error) {
	var zeroID [16]byte
	var zeroDigest [32]byte
	switch fence.Role {
	case RoleStandalone:
		if halted, err := dbHasReplicationHalt(db); err != nil {
			return RoleFence{}, replMeta, false, err
		} else if halted {
			return RoleFence{}, replMeta, false, ErrReplicationHalted
		}
		if replMeta.Term > 0 || replMeta.HeadSeq > 0 || replMeta.AppliedSeq > 0 || replMeta.LeaderID != "" {
			return RoleFence{}, replMeta, false, ErrInvalidRequest
		}
		if !isOpen && currentRole != RoleStandalone && currentRole != RoleUnknown {
			return RoleFence{}, replMeta, false, ErrInvalidRequest
		}
		if fence.HistoryID == zeroID {
			fence.HistoryID = historyID
		} else if fence.HistoryID != historyID {
			return RoleFence{}, replMeta, false, ErrReplicationDigest
		}
		return fence, replMeta, false, nil
	case RoleUnknown:
		if fence.HistoryID == zeroID {
			fence.HistoryID = historyID
		} else if fence.HistoryID != historyID {
			return RoleFence{}, replMeta, false, ErrReplicationDigest
		}
		return fence, replMeta, false, nil
	case RoleFollower:
		if isOpen && fence.HistoryID == zeroID {
			fence.HistoryID = historyID
		}
		if fence.HistoryID != historyID {
			return RoleFence{}, replMeta, false, ErrReplicationDigest
		}
		if !fence.FollowerActive(clock.MonotonicNano()) {
			return RoleFence{}, replMeta, false, ErrNotLeader
		}
		if fence.Term < replMeta.Term {
			return RoleFence{}, replMeta, false, ErrNotLeader
		}
		if fence.Term == replMeta.Term && replMeta.LeaderID != "" && replMeta.LeaderID != fence.LeaderID {
			return RoleFence{}, replMeta, false, ErrNotLeader
		}
		if fence.Term > replMeta.Term || replMeta.LeaderID != fence.LeaderID {
			nextMeta := replMeta
			nextMeta.Term = fence.Term
			nextMeta.LeaderID = fence.LeaderID
			encMeta, err := codec.EncodeReplicationMeta(nextMeta)
			if err != nil {
				return RoleFence{}, replMeta, false, err
			}
			if setErr := db.Set(prefix.ReplicationMetaKey(), encMeta, pebble.Sync); setErr != nil || fenceErr() != nil {
				return RoleFence{}, replMeta, false, joinFenceErr(setErr, fenceErr())
			}
			if !fence.FollowerActive(clock.MonotonicNano()) {
				return RoleFence{}, nextMeta, true, ErrNotLeader
			}
			return fence, nextMeta, true, nil
		}
		return fence, replMeta, false, nil
	case RoleLeader:
		if halted, err := dbHasReplicationHalt(db); err != nil || halted {
			return RoleFence{}, replMeta, false, ErrReplicationHalted
		}
		if isOpen && fence.HistoryID == zeroID {
			fence.HistoryID = historyID
		}
		if fence.HistoryID != historyID {
			return RoleFence{}, replMeta, false, ErrReplicationDigest
		}
		if !fence.LeaderActive(clock.MonotonicNano()) {
			return RoleFence{}, replMeta, false, ErrNotLeader
		}
		if fence.Term < replMeta.Term {
			return RoleFence{}, replMeta, false, ErrNotLeader
		}
		if fence.Term == replMeta.Term && replMeta.LeaderID != "" && replMeta.LeaderID != fence.LeaderID {
			return RoleFence{}, replMeta, false, ErrNotLeader
		}
		localHeadSeq, localHeadDigest := durableHeadPosition(replMeta)
		if localHeadSeq > 0 {
			if fence.ProvenHeadSeq != localHeadSeq {
				return RoleFence{}, replMeta, false, ErrReplicationSequence
			}
			if fence.ProvenHeadDigest != localHeadDigest {
				return RoleFence{}, replMeta, false, ErrReplicationDigest
			}
		} else {
			if fence.ProvenHeadSeq != 0 {
				return RoleFence{}, replMeta, false, ErrReplicationSequence
			}
			if fence.ProvenHeadDigest != zeroDigest {
				return RoleFence{}, replMeta, false, ErrReplicationDigest
			}
		}
		nextMeta := replMeta
		nextMeta.Term = fence.Term
		nextMeta.LeaderID = fence.LeaderID
		nextMeta.HeadSeq = localHeadSeq
		nextMeta.HeadDigest = localHeadDigest
		encMeta, err := codec.EncodeReplicationMeta(nextMeta)
		if err != nil {
			return RoleFence{}, replMeta, false, err
		}
		if setErr := db.Set(prefix.ReplicationMetaKey(), encMeta, pebble.Sync); setErr != nil || fenceErr() != nil {
			return RoleFence{}, replMeta, false, joinFenceErr(setErr, fenceErr())
		}
		if !fence.LeaderActive(clock.MonotonicNano()) {
			return RoleFence{}, nextMeta, true, ErrNotLeader
		}
		return fence, nextMeta, true, nil
	default:
		return RoleFence{}, replMeta, false, ErrInvalidRequest
	}
}

func (s *Store) updateRole(fence RoleFence) error {
	nextFence, nextMeta, metaChanged, err := applyRoleTransition(
		s.db,
		s.clock,
		s.historyID,
		s.roleFence.Role,
		s.replMeta,
		fence,
		false,
		func() error {
			if s.fenced.Load() {
				return s.fencedError()
			}
			return nil
		},
	)
	if errors.Is(err, ErrStoreFenced) {
		s.recordFatal(err)
		return s.fencedError()
	}
	if metaChanged {
		s.replMeta = nextMeta
		s.publishRefreshedRoot()
	}
	if err != nil {
		if metaChanged {
			s.roleFence = RoleFence{Role: RoleUnknown, HistoryID: s.historyID}
		}
		return err
	}
	s.roleFence = nextFence
	return nil
}

func (s *Store) leaderAuthorityValid(auth RoleFence) bool {
	if auth.Role != RoleLeader {
		return false
	}
	if auth.HistoryID != s.historyID || auth.Term < s.replMeta.Term {
		return false
	}
	if auth.Term == s.replMeta.Term && s.replMeta.LeaderID != "" && s.replMeta.LeaderID != auth.LeaderID {
		return false
	}
	if s.roleFence.Role != auth.Role ||
		s.roleFence.LeaderID != auth.LeaderID ||
		s.roleFence.Term != auth.Term ||
		s.roleFence.HistoryID != auth.HistoryID ||
		s.roleFence.LeaseValidUntilNs != auth.LeaseValidUntilNs {
		return false
	}
	return auth.LeaderActive(s.clock.MonotonicNano())
}

func (s *Store) followerAuthorized(peer policy.PeerGrant) bool {
	if s.roleFence.HistoryID != s.historyID || peer.Term() < s.replMeta.Term {
		return false
	}
	if peer.Term() == s.replMeta.Term && s.replMeta.LeaderID != "" && s.replMeta.LeaderID != peer.PeerID() {
		return false
	}
	return s.roleFence.FollowerAllows(peer, s.clock.MonotonicNano())
}

func (s *Store) handleClientBatch(envelopes []*writeEnvelope) {
	if halted, err := dbHasReplicationHalt(s.db); err != nil || halted {
		for _, env := range envelopes {
			_ = s.tracker.Complete(env.ticket)
			env.done <- envelopeResult{err: ErrReplicationHalted}
		}
		return
	}
	auth := s.roleFence
	if auth.Role != RoleStandalone {
		if !s.leaderAuthorityValid(auth) {
			for _, env := range envelopes {
				_ = s.tracker.Complete(env.ticket)
				env.done <- envelopeResult{err: ErrNotLeader}
			}
			return
		}
	}

	s.pubMu.Lock()
	baseRoot := s.currentRoot
	s.pubMu.Unlock()

	workingIncarnations := copyIDMap(baseRoot.vaultIncarnations)
	workingNames := copyNameMap(baseRoot.vaultNames)
	dirtyRetired := make(map[retiredPageKey]*codec.RetiredBitmapPage)
	clearedScopes := make(map[prefix.Scope]bool)

	indexedBatch := s.db.NewIndexedBatch()
	defer indexedBatch.Close()

	nowNs := s.clock.NowUnixNano()
	outcomes := make([]envelopeResult, len(envelopes))
	var replOps []codec.ReplicationOp
	succeeded := 0

	for i, env := range envelopes {
		scratch := newCmdScratch(indexedBatch)
		res, err := s.executeCommand(scratch, env.grant, env.prepared, nowNs, baseRoot.datasetID, workingIncarnations)
		if err != nil {
			outcomes[i] = envelopeResult{err: err}
			continue
		}
		ops, err := scratch.FlushTo(indexedBatch)
		if err != nil {
			outcomes[i] = envelopeResult{err: err}
			continue
		}
		replOps = append(replOps, ops...)
		for k, v := range scratch.newIncarnations {
			workingIncarnations[k] = v
		}
		for k, v := range scratch.vaultNames {
			workingNames[k] = v
		}
		for sc := range scratch.clearedScopes {
			clearedScopes[sc] = true
			for rpk := range dirtyRetired {
				if rpk.Scope == sc {
					delete(dirtyRetired, rpk)
				}
			}
		}
		for rpk, pg := range scratch.dirtyRetiredPages {
			dirtyRetired[rpk] = pg
		}
		succeeded++
		outcomes[i] = envelopeResult{
			commit: Commit{
				Ticket: env.ticket,
				Result: res,
			},
		}
	}

	if succeeded == 0 {
		for i, env := range envelopes {
			_ = s.tracker.Complete(env.ticket)
			env.done <- outcomes[i]
		}
		return
	}

	nextSeq := baseRoot.seq + 1
	nextReplMeta := s.replMeta

	if auth.Role == RoleLeader {
		if !s.leaderAuthorityValid(auth) {
			for _, env := range envelopes {
				_ = s.tracker.Complete(env.ticket)
				env.done <- envelopeResult{err: ErrNotLeader}
			}
			return
		}
		entrySeq := max(nextReplMeta.HeadSeq, nextReplMeta.AppliedSeq) + 1
		if entrySeq > nextSeq {
			nextSeq = entrySeq
		}
		prevDigest := nextReplMeta.HeadDigest
		if nextReplMeta.HeadSeq < nextReplMeta.AppliedSeq {
			prevDigest = nextReplMeta.AppliedDigest
		}
		entry := codec.ReplicationEntry{
			Seq:         entrySeq,
			Term:        auth.Term,
			HistoryID:   auth.HistoryID,
			TimestampNs: nowNs,
			PrevDigest:  prevDigest,
			Ops:         replOps,
		}
		entry.EntryDigest = entry.ComputeEntryDigest()
		encEntry, err := codec.EncodeReplicationEntry(entry)
		if err != nil {
			s.failBatch(envelopes, err)
			return
		}
		if err := indexedBatch.Set(prefix.ReplicationEntryKey(entrySeq), encEntry, nil); err != nil {
			s.failBatch(envelopes, err)
			return
		}
		encProof, err := codec.EncodeReplicationChainProof(codec.ReplicationChainProof{
			Seq:         entrySeq,
			Term:        auth.Term,
			HistoryID:   auth.HistoryID,
			PrevDigest:  prevDigest,
			EntryDigest: entry.EntryDigest,
		})
		if err != nil {
			s.failBatch(envelopes, err)
			return
		}
		if err := indexedBatch.Set(prefix.ReplicationChainProofKey(entrySeq), encProof, nil); err != nil {
			s.failBatch(envelopes, err)
			return
		}
		nextReplMeta.Term = auth.Term
		nextReplMeta.LeaderID = auth.LeaderID
		nextReplMeta.HeadSeq = entrySeq
		nextReplMeta.HeadDigest = entry.EntryDigest
		encMeta, err := codec.EncodeReplicationMeta(nextReplMeta)
		if err != nil {
			s.failBatch(envelopes, err)
			return
		}
		if err := indexedBatch.Set(prefix.ReplicationMetaKey(), encMeta, nil); err != nil {
			s.failBatch(envelopes, err)
			return
		}
	}

	nodeRoot := codec.NodeRoot{
		Format:        2,
		MinReader:     2,
		ActiveDataset: baseRoot.datasetID,
		ActiveSeq:     nextSeq,
		HistoryID:     s.historyID,
		RootRev:       nextSeq,
	}
	encRoot, err := codec.EncodeNodeRoot(nodeRoot)
	if err != nil {
		s.failBatch(envelopes, err)
		return
	}
	if err := indexedBatch.Set(prefix.NodeRootKey(), encRoot, nil); err != nil {
		s.failBatch(envelopes, err)
		return
	}

	if auth.Role == RoleLeader && !s.leaderAuthorityValid(auth) {
		for _, env := range envelopes {
			_ = s.tracker.Complete(env.ticket)
			env.done <- envelopeResult{err: ErrNotLeader}
		}
		return
	}

	if err := indexedBatch.Commit(pebble.Sync); err != nil || s.fenced.Load() {
		s.recordFatal(err)
		fenceErr := s.fencedError()
		for _, env := range envelopes {
			_ = s.tracker.Complete(env.ticket)
			env.done <- envelopeResult{err: fenceErr}
		}
		return
	}

	if auth.Role == RoleLeader && !s.leaderAuthorityValid(auth) {
		s.fenced.Store(true)
		for _, env := range envelopes {
			_ = s.tracker.Complete(env.ticket)
			env.done <- envelopeResult{err: errors.Join(ErrNotLeader, ErrStoreFenced)}
		}
		return
	}

	s.replMeta = nextReplMeta

	newRetiredPages := baseRoot.retiredPages
	if len(dirtyRetired) > 0 || len(clearedScopes) > 0 {
		nextMap := make(map[retiredPageKey]codec.RetiredBitmapPage, len(baseRoot.retiredPages)+len(dirtyRetired))
		for k, v := range baseRoot.retiredPages {
			if clearedScopes[k.Scope] {
				continue
			}
			nextMap[k] = v
		}
		for k, pg := range dirtyRetired {
			if pg == nil {
				delete(nextMap, k)
			} else {
				nextMap[k] = *pg
			}
		}
		newRetiredPages = nextMap
	}

	newSnap := s.db.NewSnapshot()
	newRoot := &snapshotRoot{
		snap:              newSnap,
		cacheGen:          baseRoot.cacheGen,
		datasetID:         baseRoot.datasetID,
		seq:               nextSeq,
		policyRev:         baseRoot.policyRev,
		spaceRev:          baseRoot.spaceRev,
		vaultIncarnations: workingIncarnations,
		vaultNames:        workingNames,
		retiredPages:      newRetiredPages,
		refs:              1,
	}
	s.publishRoot(newRoot)

	for i, env := range envelopes {
		if outcomes[i].err == nil {
			outcomes[i].commit.Seq = nextSeq
		}
		_ = s.tracker.Complete(env.ticket)
		env.done <- outcomes[i]
	}
}

func (s *Store) applyReplicaEntry(peer policy.PeerGrant, entry codec.ReplicationEntry) (ReplicationPosition, error) {
	if !s.followerAuthorized(peer) {
		return ReplicationPosition{}, errors.Join(ErrNotLeader, policy.ErrInvalidPeerGrant)
	}
	if halted, err := dbHasReplicationHalt(s.db); err != nil || halted {
		return ReplicationPosition{}, ErrReplicationHalted
	}

	if peer.HistoryID() != entry.HistoryID || entry.HistoryID != s.historyID {
		return ReplicationPosition{}, ErrReplicationDigest
	}
	if entry.Term == 0 || entry.Term > peer.Term() {
		return ReplicationPosition{}, errors.Join(ErrNotLeader, policy.ErrInvalidPeerGrant)
	}
	if entry.EntryDigest != entry.ComputeEntryDigest() {
		return ReplicationPosition{}, ErrReplicationDigest
	}
	if entry.Seq == 0 {
		return ReplicationPosition{}, ErrReplicationSequence
	}

	localHeadSeq, localHeadDigest := durableHeadPosition(s.replMeta)

	if entry.Seq <= localHeadSeq {
		retained, found, err := s.lookupRetainedDigest(entry.Seq)
		if err != nil {
			return ReplicationPosition{}, err
		}
		if !found {
			return ReplicationPosition{}, ErrReplicationSequence
		}
		if retained != entry.EntryDigest {
			if !s.followerAuthorized(peer) {
				return ReplicationPosition{}, errors.Join(ErrNotLeader, policy.ErrInvalidPeerGrant)
			}
			haltErr := s.persistReplicationHalt(codec.ReplHalt{
				Reason:       "divergent_entry_conflicts_with_durable_head",
				PositionKind: "head",
				LocalSeq:     localHeadSeq,
				LocalDigest:  localHeadDigest,
				LeaderID:     peer.PeerID(),
				LeaderTerm:   peer.Term(),
				RecordedAtNs: s.clock.NowUnixNano(),
			})
			if haltErr != nil {
				return ReplicationPosition{}, haltErr
			}
			return ReplicationPosition{}, errors.Join(ErrReplicationHalted, ErrReplicationDigest)
		}
		if entry.Seq <= s.replMeta.AppliedSeq {
			if !s.followerAuthorized(peer) {
				return ReplicationPosition{}, errors.Join(ErrNotLeader, policy.ErrInvalidPeerGrant)
			}
			return ReplicationPosition{Seq: entry.Seq, Digest: retained}, nil
		}
		if entry.Seq != s.replMeta.AppliedSeq+1 {
			return ReplicationPosition{}, ErrReplicationSequence
		}
		if entry.PrevDigest != s.replMeta.AppliedDigest {
			return ReplicationPosition{}, ErrReplicationDigest
		}
		nextMeta := s.replMeta
		nextTerm := max(nextMeta.Term, peer.Term(), entry.Term)
		if nextTerm > nextMeta.Term || nextMeta.LeaderID == "" {
			nextMeta.LeaderID = peer.PeerID()
		}
		nextMeta.Term = nextTerm
		nextMeta.AppliedSeq = entry.Seq
		nextMeta.AppliedDigest = retained
		encMeta, err := codec.EncodeReplicationMeta(nextMeta)
		if err != nil {
			return ReplicationPosition{}, err
		}
		if !s.followerAuthorized(peer) {
			return ReplicationPosition{}, errors.Join(ErrNotLeader, policy.ErrInvalidPeerGrant)
		}
		if err := s.db.Set(prefix.ReplicationMetaKey(), encMeta, pebble.Sync); err != nil || s.fenced.Load() {
			s.recordFatal(err)
			return ReplicationPosition{}, s.fencedError()
		}
		if !s.followerAuthorized(peer) {
			s.fenced.Store(true)
			return ReplicationPosition{}, errors.Join(ErrNotLeader, ErrStoreFenced)
		}
		s.replMeta = nextMeta
		s.publishRefreshedRoot()
		return ReplicationPosition{Seq: nextMeta.AppliedSeq, Digest: nextMeta.AppliedDigest}, nil
	}

	if entry.Seq != localHeadSeq+1 {
		return ReplicationPosition{}, ErrReplicationSequence
	}
	if entry.PrevDigest != localHeadDigest {
		if localHeadSeq > 0 {
			if !s.followerAuthorized(peer) {
				return ReplicationPosition{}, errors.Join(ErrNotLeader, policy.ErrInvalidPeerGrant)
			}
			haltErr := s.persistReplicationHalt(codec.ReplHalt{
				Reason:       "divergent_prev_digest_from_durable_head",
				PositionKind: "head",
				LocalSeq:     localHeadSeq,
				LocalDigest:  localHeadDigest,
				LeaderID:     peer.PeerID(),
				LeaderTerm:   peer.Term(),
				RecordedAtNs: s.clock.NowUnixNano(),
			})
			if haltErr != nil {
				return ReplicationPosition{}, haltErr
			}
			return ReplicationPosition{}, errors.Join(ErrReplicationHalted, ErrReplicationDigest)
		}
		return ReplicationPosition{}, ErrReplicationDigest
	}

	s.pubMu.Lock()
	baseRoot := s.currentRoot
	s.pubMu.Unlock()

	workingIncarnations := copyIDMap(baseRoot.vaultIncarnations)
	workingNames := copyNameMap(baseRoot.vaultNames)
	var workingRetired map[retiredPageKey]codec.RetiredBitmapPage
	cloneRetired := func() map[retiredPageKey]codec.RetiredBitmapPage {
		if workingRetired == nil {
			workingRetired = make(map[retiredPageKey]codec.RetiredBitmapPage, len(baseRoot.retiredPages)+4)
			for k, v := range baseRoot.retiredPages {
				workingRetired[k] = v
			}
		}
		return workingRetired
	}

	batch := s.db.NewBatch()
	defer batch.Close()

	var maxAppliedVecSeq uint64
	for _, op := range entry.Ops {
		switch op.Kind {
		case codec.ReplOpSet:
			if err := codec.ValidateReplicatedKeyAndEnvelope(op.Key, op.Value); err != nil {
				return ReplicationPosition{}, err
			}
			if dsID, ok := prefix.KeyDatasetID(op.Key); ok && dsID != baseRoot.datasetID {
				return ReplicationPosition{}, ErrReplicationDigest
			}
			if err := batch.Set(op.Key, op.Value, nil); err != nil {
				return ReplicationPosition{}, err
			}
			if seq := extractVectorSeqFromKV(op.Key, op.Value); seq > maxAppliedVecSeq {
				maxAppliedVecSeq = seq
			}
			if err := applyIncrementalSet(op.Key, op.Value, baseRoot.datasetID, workingIncarnations, workingNames, cloneRetired); err != nil {
				return ReplicationPosition{}, err
			}
		case codec.ReplOpDelete:
			if err := prefix.ValidateReplicatedKey(op.Key); err != nil {
				return ReplicationPosition{}, err
			}
			if dsID, ok := prefix.KeyDatasetID(op.Key); ok && dsID != baseRoot.datasetID {
				return ReplicationPosition{}, ErrReplicationDigest
			}
			if err := batch.Delete(op.Key, nil); err != nil {
				return ReplicationPosition{}, err
			}
			applyIncrementalDelete(op.Key, baseRoot.datasetID, workingIncarnations, workingNames, cloneRetired)
		case codec.ReplOpDeleteRange:
			if err := prefix.ValidateReplicatedRange(op.Key, op.EndKey); err != nil {
				return ReplicationPosition{}, err
			}
			if err := batch.DeleteRange(op.Key, op.EndKey, nil); err != nil {
				return ReplicationPosition{}, err
			}
			curRetired := baseRoot.retiredPages
			if workingRetired != nil {
				curRetired = workingRetired
			}
			applyIncrementalDeleteRange(op.Key, op.EndKey, baseRoot.datasetID, workingIncarnations, workingNames, curRetired, cloneRetired)
		default:
			return ReplicationPosition{}, ErrInvalidRequest
		}
	}

	encEntry, err := codec.EncodeReplicationEntry(entry)
	if err != nil {
		return ReplicationPosition{}, err
	}
	if err := batch.Set(prefix.ReplicationEntryKey(entry.Seq), encEntry, nil); err != nil {
		return ReplicationPosition{}, err
	}
	encProof, err := codec.EncodeReplicationChainProof(codec.ReplicationChainProof{
		Seq:         entry.Seq,
		Term:        entry.Term,
		HistoryID:   entry.HistoryID,
		PrevDigest:  entry.PrevDigest,
		EntryDigest: entry.EntryDigest,
	})
	if err != nil {
		return ReplicationPosition{}, err
	}
	if err := batch.Set(prefix.ReplicationChainProofKey(entry.Seq), encProof, nil); err != nil {
		return ReplicationPosition{}, err
	}

	nextMeta := s.replMeta
	nextTerm := max(nextMeta.Term, peer.Term(), entry.Term)
	if nextTerm > nextMeta.Term || nextMeta.LeaderID == "" {
		nextMeta.LeaderID = peer.PeerID()
	}
	nextMeta.Term = nextTerm
	nextMeta.AppliedSeq = entry.Seq
	nextMeta.AppliedDigest = entry.EntryDigest
	nextMeta.HeadSeq = entry.Seq
	nextMeta.HeadDigest = entry.EntryDigest
	encMeta, err := codec.EncodeReplicationMeta(nextMeta)
	if err != nil {
		return ReplicationPosition{}, err
	}
	if err := batch.Set(prefix.ReplicationMetaKey(), encMeta, nil); err != nil {
		return ReplicationPosition{}, err
	}

	nextSeq := max(baseRoot.seq+1, entry.Seq)
	encRoot, err := codec.EncodeNodeRoot(codec.NodeRoot{
		Format:        2,
		MinReader:     2,
		ActiveDataset: baseRoot.datasetID,
		ActiveSeq:     nextSeq,
		HistoryID:     s.historyID,
		RootRev:       nextSeq,
	})
	if err != nil {
		return ReplicationPosition{}, err
	}
	if err := batch.Set(prefix.NodeRootKey(), encRoot, nil); err != nil {
		return ReplicationPosition{}, err
	}

	if !s.followerAuthorized(peer) {
		return ReplicationPosition{}, errors.Join(ErrNotLeader, policy.ErrInvalidPeerGrant)
	}

	if err := batch.Commit(pebble.Sync); err != nil || s.fenced.Load() {
		s.recordFatal(err)
		return ReplicationPosition{}, s.fencedError()
	}

	if !s.followerAuthorized(peer) {
		s.fenced.Store(true)
		return ReplicationPosition{}, errors.Join(ErrNotLeader, ErrStoreFenced)
	}

	s.replMeta = nextMeta
	if maxAppliedVecSeq > 0 {
		s.advanceVecSeqCounter(maxAppliedVecSeq)
	}

	nextRetired := baseRoot.retiredPages
	if workingRetired != nil {
		nextRetired = workingRetired
	}
	newSnap := s.db.NewSnapshot()
	s.publishRoot(&snapshotRoot{
		snap:              newSnap,
		cacheGen:          baseRoot.cacheGen,
		datasetID:         baseRoot.datasetID,
		seq:               nextSeq,
		policyRev:         baseRoot.policyRev,
		spaceRev:          baseRoot.spaceRev,
		vaultIncarnations: workingIncarnations,
		vaultNames:        workingNames,
		retiredPages:      nextRetired,
		refs:              1,
	})

	return ReplicationPosition{Seq: nextMeta.AppliedSeq, Digest: nextMeta.AppliedDigest}, nil
}

func (s *Store) installVerifiedSnapshot(peer policy.PeerGrant, recovery policy.RecoveryGrant, hasRecovery bool, snap *VerifiedSnapshot) error {
	if !s.followerAuthorized(peer) {
		return errors.Join(ErrNotLeader, policy.ErrInvalidPeerGrant)
	}
	if snap == nil || !snap.verified {
		return ErrReplicationDigest
	}
	manifest := snap.manifest
	if err := validateSnapshotManifestHeader(manifest); err != nil {
		return err
	}
	if peer.HistoryID() != s.historyID || manifest.HistoryID != s.historyID {
		return ErrReplicationDigest
	}

	if hasRecovery {
		if !recovery.LiveAt(s.clock.MonotonicNano()) {
			return policy.ErrInvalidRecoveryGrant
		}
		if recovery.HistoryID() != s.historyID ||
			recovery.TargetDatasetID() != manifest.DatasetID ||
			recovery.TargetSeq() != manifest.Position.Seq ||
			recovery.TargetDigest() != manifest.Position.Digest ||
			recovery.ContentDigest() != manifest.ContentDigest {
			return policy.ErrInvalidRecoveryGrant
		}
	} else {
		if manifest.DatasetID != s.datasetID {
			return ErrReplicationDigest
		}
	}

	localHeadSeq, localHeadDigest := durableHeadPosition(s.replMeta)
	allowRollback := hasRecovery && recovery.AllowRollback()
	if err := verifySnapshotPrefixProofs(manifest, localHeadSeq, localHeadDigest, hasRecovery, allowRollback); err != nil {
		return err
	}

	iter, err := snap.OpenIterator()
	if err != nil {
		return err
	}
	defer func() { _ = iter.Close() }()

	batch := s.db.NewBatch()
	defer batch.Close()

	replicatedPrefixes := []byte{
		prefix.DatasetGlobal,
		prefix.VaultAuthoritative,
		prefix.VaultDerivedIndex,
		prefix.VaultPrivateState,
	}
	for _, top := range replicatedPrefixes {
		lo := []byte{top}
		if err := batch.DeleteRange(lo, prefix.PrefixUpperBound(lo), nil); err != nil {
			return err
		}
	}

	kvHasher := sha256.New()
	var prevKey []byte
	var entryCount uint64
	var dataEntryCount uint64
	var totalBytes uint64
	var maxSnapVecSeq uint64

	for {
		kv, ok, err := iter.Next()
		if err != nil {
			return err
		}
		if !ok {
			break
		}
		if int64(len(kv.Key))+int64(len(kv.Value)) > DefaultMaxSingleCommandBytes {
			return ErrTooLarge
		}
		if prevKey != nil && bytes.Compare(prevKey, kv.Key) >= 0 {
			return ErrReplicationDigest
		}
		if err := codec.ValidateKeyAndEnvelope(kv.Key, kv.Value); err != nil {
			return err
		}
		if kv.Key[0] != prefix.Replication {
			dsID, hasDS := prefix.KeyDatasetID(kv.Key)
			if !hasDS || dsID != manifest.DatasetID {
				return ErrReplicationDigest
			}
			dataEntryCount++
			if err := batch.Set(kv.Key, kv.Value, nil); err != nil {
				return err
			}
			if seq := extractVectorSeqFromKV(kv.Key, kv.Value); seq > maxSnapVecSeq {
				maxSnapVecSeq = seq
			}
		}
		writeKVToHash(kvHasher, kv.Key, kv.Value)
		prevKey = append(prevKey[:0], kv.Key...)
		entryCount++
		totalBytes += uint64(len(kv.Key)) + uint64(len(kv.Value))
	}

	if manifest.Position.Seq > 0 && dataEntryCount == 0 {
		return ErrReplicationDigest
	}
	var kvSum [32]byte
	kvHasher.Sum(kvSum[:0])
	gotContentDigest := computeSnapshotContentDigest(
		manifest.DatasetID,
		manifest.HistoryID,
		manifest.Position,
		entryCount,
		totalBytes,
		kvSum,
	)
	if entryCount != manifest.EntryCount || totalBytes != manifest.TotalBytes || gotContentDigest != manifest.ContentDigest {
		return ErrReplicationDigest
	}

	if hasRecovery && recovery.ClearHalt() {
		if err := batch.Delete(prefix.ReplicationHaltKey(), nil); err != nil {
			return err
		}
	}
	if hasRecovery && (recovery.ClearHalt() || recovery.AllowRollback()) {
		if err := batch.DeleteRange([]byte{prefix.Replication, prefix.KindReplEntry}, []byte{prefix.Replication, prefix.KindReplMeta}, nil); err != nil {
			return err
		}
	}

	for _, proof := range manifest.PrefixProofs {
		if proof.Seq == 0 || proof.Seq > manifest.Position.Seq {
			continue
		}
		encProof, err := codec.EncodeReplicationChainProof(proof)
		if err != nil {
			return err
		}
		if err := batch.Set(prefix.ReplicationChainProofKey(proof.Seq), encProof, nil); err != nil {
			return err
		}
	}

	nextMeta := s.replMeta
	if peer.Term() > nextMeta.Term || nextMeta.LeaderID == "" {
		nextMeta.LeaderID = peer.PeerID()
	}
	nextMeta.Term = max(nextMeta.Term, peer.Term())
	nextMeta.AppliedSeq = manifest.Position.Seq
	nextMeta.AppliedDigest = manifest.Position.Digest
	nextMeta.HeadSeq = manifest.Position.Seq
	nextMeta.HeadDigest = manifest.Position.Digest
	encMeta, err := codec.EncodeReplicationMeta(nextMeta)
	if err != nil {
		return err
	}
	if err := batch.Set(prefix.ReplicationMetaKey(), encMeta, nil); err != nil {
		return err
	}

	encRoot, err := codec.EncodeNodeRoot(codec.NodeRoot{
		Format:        2,
		MinReader:     2,
		ActiveDataset: manifest.DatasetID,
		ActiveSeq:     manifest.Position.Seq,
		HistoryID:     s.historyID,
		RootRev:       manifest.Position.Seq,
	})
	if err != nil {
		return err
	}
	if err := batch.Set(prefix.NodeRootKey(), encRoot, nil); err != nil {
		return err
	}

	if !s.followerAuthorized(peer) {
		return errors.Join(ErrNotLeader, policy.ErrInvalidPeerGrant)
	}
	if hasRecovery && !recovery.LiveAt(s.clock.MonotonicNano()) {
		return policy.ErrInvalidRecoveryGrant
	}

	if err := batch.Commit(pebble.Sync); err != nil || s.fenced.Load() {
		s.recordFatal(err)
		return s.fencedError()
	}

	if !s.followerAuthorized(peer) {
		s.fenced.Store(true)
		return errors.Join(ErrNotLeader, ErrStoreFenced)
	}
	if hasRecovery && !recovery.LiveAt(s.clock.MonotonicNano()) {
		s.fenced.Store(true)
		return errors.Join(policy.ErrInvalidRecoveryGrant, ErrStoreFenced)
	}

	s.pubMu.Lock()
	s.datasetID = manifest.DatasetID
	s.pubMu.Unlock()
	s.replMeta = nextMeta
	if maxSnapVecSeq > 0 {
		s.advanceVecSeqCounter(maxSnapVecSeq)
	}
	s.cacheGen++

	newSnap := s.db.NewSnapshot()
	incarnations, names, err := scanVaultRegistrations(newSnap, manifest.DatasetID)
	if err != nil {
		_ = newSnap.Close()
		s.fenced.Store(true)
		return err
	}
	retiredPages, err := scanRetiredBitmapPagesForVaults(newSnap, manifest.DatasetID, incarnations)
	if err != nil {
		_ = newSnap.Close()
		s.fenced.Store(true)
		return err
	}
	s.publishRoot(&snapshotRoot{
		snap:              newSnap,
		cacheGen:          s.cacheGen,
		datasetID:         manifest.DatasetID,
		seq:               manifest.Position.Seq,
		vaultIncarnations: incarnations,
		vaultNames:        names,
		retiredPages:      retiredPages,
		refs:              1,
	})
	return nil
}

func (s *Store) failBatch(envelopes []*writeEnvelope, err error) {
	for _, env := range envelopes {
		_ = s.tracker.Complete(env.ticket)
		env.done <- envelopeResult{err: err}
	}
}

func (s *Store) pinCurrentRoot() *snapshotRoot {
	s.pubMu.Lock()
	root := s.currentRoot
	if root != nil {
		root.refs++
	}
	s.pubMu.Unlock()
	return root
}

func (s *Store) publishRefreshedRoot() {
	s.pubMu.Lock()
	base := s.currentRoot
	s.pubMu.Unlock()
	if base == nil {
		return
	}
	s.publishRoot(&snapshotRoot{
		snap:              s.db.NewSnapshot(),
		cacheGen:          base.cacheGen,
		datasetID:         base.datasetID,
		seq:               base.seq,
		policyRev:         base.policyRev,
		spaceRev:          base.spaceRev,
		vaultIncarnations: base.vaultIncarnations,
		vaultNames:        base.vaultNames,
		retiredPages:      base.retiredPages,
		refs:              1,
	})
}

func (s *Store) publishRoot(next *snapshotRoot) {
	var shouldCloseSnap *pebble.Snapshot
	s.pubMu.Lock()
	old := s.currentRoot
	s.currentRoot = next
	s.activeRoots++
	if old != nil {
		old.refs--
		if old.refs == 0 {
			shouldCloseSnap = old.snap
		}
	}
	s.pubMu.Unlock()
	if shouldCloseSnap != nil {
		_ = s.closeSnapshotAndRelease(shouldCloseSnap)
	}
}

func (s *Store) releaseRoot(root *snapshotRoot) error {
	if root == nil {
		return nil
	}
	var shouldCloseSnap *pebble.Snapshot
	s.pubMu.Lock()
	root.refs--
	if root.refs == 0 {
		shouldCloseSnap = root.snap
	}
	s.pubMu.Unlock()
	if shouldCloseSnap != nil {
		return s.closeSnapshotAndRelease(shouldCloseSnap)
	}
	return nil
}

func (s *Store) closeSnapshotAndRelease(snap *pebble.Snapshot) error {
	if snap != nil {
		_ = snap.Close()
	}
	var shouldCloseDB bool
	s.pubMu.Lock()
	s.activeRoots--
	if s.dbCloseRequested && s.activeRoots == 0 && !s.dbClosing {
		s.dbClosing = true
		shouldCloseDB = true
	}
	s.pubMu.Unlock()
	if shouldCloseDB {
		err := s.db.Close()
		s.dbCloseErr = err
		close(s.dbClosedCh)
		return err
	}
	return nil
}

func (s *Store) nextVectorSeq() uint64 {
	return s.vecSeqCounter.Add(1)
}

func (s *Store) advanceVecSeqCounter(seq uint64) {
	for {
		cur := s.vecSeqCounter.Load()
		if seq <= cur {
			return
		}
		if s.vecSeqCounter.CompareAndSwap(cur, seq) {
			return
		}
	}
}

func (s *Store) lookupRetainedDigest(seq uint64) ([32]byte, bool, error) {
	if raw, closer, err := s.db.Get(prefix.ReplicationEntryKey(seq)); err == nil {
		entry, decErr := codec.DecodeReplicationEntry(raw)
		_ = closer.Close()
		if decErr != nil {
			return [32]byte{}, false, decErr
		}
		return entry.EntryDigest, true, nil
	} else if !errors.Is(err, pebble.ErrNotFound) {
		return [32]byte{}, false, err
	}
	if raw, closer, err := s.db.Get(prefix.ReplicationChainProofKey(seq)); err == nil {
		proof, decErr := codec.DecodeReplicationChainProof(raw)
		_ = closer.Close()
		if decErr != nil {
			return [32]byte{}, false, decErr
		}
		return proof.EntryDigest, true, nil
	} else if !errors.Is(err, pebble.ErrNotFound) {
		return [32]byte{}, false, err
	}
	if seq == s.replMeta.HeadSeq && seq > 0 {
		return s.replMeta.HeadDigest, true, nil
	}
	if seq == s.replMeta.AppliedSeq && seq > 0 {
		return s.replMeta.AppliedDigest, true, nil
	}
	return [32]byte{}, false, nil
}

func dbHasReplicationHalt(r pebble.Reader) (bool, error) {
	_, closer, err := r.Get(prefix.ReplicationHaltKey())
	if errors.Is(err, pebble.ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, closer.Close()
}

func collectSnapshotProofs(r pebble.Reader, meta codec.ReplicationMeta) ([]codec.ReplicationChainProof, error) {
	headSeq, _ := durableHeadPosition(meta)
	seen := make(map[uint64]codec.ReplicationChainProof)

	proofLo := []byte{prefix.Replication, prefix.KindReplChainProof}
	pit, err := r.NewIter(&pebble.IterOptions{
		LowerBound: proofLo,
		UpperBound: []byte{prefix.Replication, prefix.KindReplMeta},
	})
	if err != nil {
		return nil, err
	}
	for pit.First(); pit.Valid(); pit.Next() {
		proof, decErr := codec.DecodeReplicationChainProof(pit.Value())
		if decErr != nil {
			_ = pit.Close()
			return nil, decErr
		}
		if proof.Seq > 0 && proof.Seq <= headSeq {
			seen[proof.Seq] = proof
		}
	}
	if err := pit.Error(); err != nil {
		_ = pit.Close()
		return nil, err
	}
	if err := pit.Close(); err != nil {
		return nil, err
	}

	entryLo := []byte{prefix.Replication, prefix.KindReplEntry}
	it, err := r.NewIter(&pebble.IterOptions{
		LowerBound: entryLo,
		UpperBound: []byte{prefix.Replication, prefix.KindReplChainProof},
	})
	if err != nil {
		return nil, err
	}
	for it.First(); it.Valid(); it.Next() {
		entry, decErr := codec.DecodeReplicationEntry(it.Value())
		if decErr != nil {
			_ = it.Close()
			return nil, decErr
		}
		if entry.Seq > 0 && entry.Seq <= headSeq {
			if _, exists := seen[entry.Seq]; !exists {
				seen[entry.Seq] = codec.ReplicationChainProof{
					Seq:         entry.Seq,
					Term:        entry.Term,
					HistoryID:   entry.HistoryID,
					PrevDigest:  entry.PrevDigest,
					EntryDigest: entry.EntryDigest,
				}
			}
		}
	}
	if err := it.Error(); err != nil {
		_ = it.Close()
		return nil, err
	}
	if err := it.Close(); err != nil {
		return nil, err
	}

	out := make([]codec.ReplicationChainProof, 0, len(seen))
	for _, proof := range seen {
		out = append(out, proof)
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].Seq < out[j].Seq
	})
	return out, nil
}

func extractVectorSeqFromKV(key, val []byte) uint64 {
	if len(key) < 50 {
		return 0
	}
	switch key[0] {
	case prefix.VaultDerivedIndex:
		switch key[49] {
		case prefix.KindIdxOrderedVectorDelta:
			if _, _, seq, _, err := prefix.ParseOrderedVectorDeltaKey(key); err == nil {
				return seq
			}
		case prefix.KindIdxChangedVectorDelta:
			if d, err := codec.DecodeChangedVectorDelta(val); err == nil {
				return d.VectorSeq
			}
		}
	case prefix.VaultAuthoritative:
		if key[49] == prefix.KindAuthVector {
			if vec, err := codec.DecodeVector(val); err == nil {
				return vec.VectorSeq
			}
		}
	}
	return 0
}

func applyIncrementalSet(
	key, val []byte,
	datasetID [16]byte,
	incarnations map[[16]byte][16]byte,
	names map[string][16]byte,
	cloneRetired func() map[retiredPageKey]codec.RetiredBitmapPage,
) error {
	switch key[0] {
	case prefix.DatasetGlobal:
		if len(key) >= 2 && key[1] == prefix.KindGlobalVaultByName {
			dsID, _, err := prefix.ParseGlobalVaultByNameKey(key)
			if err == nil && dsID == datasetID {
				reg, decErr := codec.DecodeVaultRegistration(val)
				if decErr != nil {
					return decErr
				}
				incarnations[reg.VaultID] = reg.IncarnationID
				names[reg.Name] = reg.VaultID
			}
		}
	case prefix.VaultDerivedIndex:
		if len(key) == 58 && key[49] == prefix.KindIdxRetiredBitmapPage {
			scope, pageIdx, err := prefix.ParseRetiredBitmapPageKey(key)
			if err == nil {
				page, decErr := codec.DecodeRetiredBitmapPage(val)
				if decErr != nil {
					return decErr
				}
				cloneRetired()[retiredPageKey{Scope: scope, Page: pageIdx}] = page
			}
		}
	}
	return nil
}

func applyIncrementalDelete(
	key []byte,
	datasetID [16]byte,
	incarnations map[[16]byte][16]byte,
	names map[string][16]byte,
	cloneRetired func() map[retiredPageKey]codec.RetiredBitmapPage,
) {
	switch key[0] {
	case prefix.DatasetGlobal:
		if len(key) >= 2 && key[1] == prefix.KindGlobalVaultByName {
			dsID, name, err := prefix.ParseGlobalVaultByNameKey(key)
			if err == nil && dsID == datasetID {
				if vid, ok := names[name]; ok {
					delete(incarnations, vid)
					delete(names, name)
				}
			}
		}
	case prefix.VaultDerivedIndex:
		if len(key) == 58 && key[49] == prefix.KindIdxRetiredBitmapPage {
			scope, pageIdx, err := prefix.ParseRetiredBitmapPageKey(key)
			if err == nil {
				delete(cloneRetired(), retiredPageKey{Scope: scope, Page: pageIdx})
			}
		}
	}
}

func applyIncrementalDeleteRange(
	lower, upper []byte,
	datasetID [16]byte,
	incarnations map[[16]byte][16]byte,
	names map[string][16]byte,
	baseRetired map[retiredPageKey]codec.RetiredBitmapPage,
	cloneRetired func() map[retiredPageKey]codec.RetiredBitmapPage,
) {
	switch lower[0] {
	case prefix.DatasetGlobal:
		for name, vid := range names {
			k := prefix.GlobalVaultByNameKey(datasetID, name)
			if bytes.Compare(k, lower) >= 0 && bytes.Compare(k, upper) < 0 {
				delete(names, name)
				delete(incarnations, vid)
			}
		}
	case prefix.VaultDerivedIndex:
		var toDelete []retiredPageKey
		for rpk := range baseRetired {
			k := prefix.RetiredBitmapPageKey(rpk.Scope, rpk.Page)
			if bytes.Compare(k, lower) >= 0 && bytes.Compare(k, upper) < 0 {
				toDelete = append(toDelete, rpk)
			}
		}
		if len(toDelete) > 0 {
			m := cloneRetired()
			for _, rpk := range toDelete {
				delete(m, rpk)
			}
		}
	}
}

func loadOrInitNodeRoot(db *pebble.DB, datasetID, historyID [16]byte) (codec.NodeRoot, error) {
	raw, closer, err := db.Get(prefix.NodeRootKey())
	if err == nil {
		rec, decErr := codec.DecodeNodeRoot(raw)
		closer.Close()
		return rec, decErr
	}
	if !errors.Is(err, pebble.ErrNotFound) {
		return codec.NodeRoot{}, err
	}
	rec := codec.NodeRoot{
		Format:        2,
		MinReader:     2,
		ActiveDataset: datasetID,
		ActiveSeq:     0,
		HistoryID:     historyID,
		RootRev:       0,
	}
	enc, err := codec.EncodeNodeRoot(rec)
	if err != nil {
		return codec.NodeRoot{}, err
	}
	if err := db.Set(prefix.NodeRootKey(), enc, pebble.Sync); err != nil {
		return codec.NodeRoot{}, errors.Join(ErrStoreFenced, err)
	}
	return rec, nil
}

func loadReplicationMeta(db *pebble.DB) (codec.ReplicationMeta, error) {
	return loadReplicationMetaReader(db)
}

func loadReplicationMetaReader(r pebble.Reader) (codec.ReplicationMeta, error) {
	raw, closer, err := r.Get(prefix.ReplicationMetaKey())
	if errors.Is(err, pebble.ErrNotFound) {
		return codec.ReplicationMeta{}, nil
	}
	if err != nil {
		return codec.ReplicationMeta{}, err
	}
	meta, decErr := codec.DecodeReplicationMeta(raw)
	closer.Close()
	return meta, decErr
}

func scanVaultRegistrations(r pebble.Reader, datasetID [16]byte) (map[[16]byte][16]byte, map[string][16]byte, error) {
	incarnations := make(map[[16]byte][16]byte)
	names := make(map[string][16]byte)
	lo := make([]byte, 2+prefix.ID16Len)
	lo[0] = prefix.DatasetGlobal
	lo[1] = prefix.KindGlobalVaultByName
	copy(lo[2:], datasetID[:])
	it, err := r.NewIter(&pebble.IterOptions{
		LowerBound: lo,
		UpperBound: prefix.PrefixUpperBound(lo),
	})
	if err != nil {
		return nil, nil, err
	}
	for it.First(); it.Valid(); it.Next() {
		reg, err := codec.DecodeVaultRegistration(it.Value())
		if err != nil {
			it.Close()
			return nil, nil, err
		}
		incarnations[reg.VaultID] = reg.IncarnationID
		names[reg.Name] = reg.VaultID
	}
	iterErr := it.Error()
	closeErr := it.Close()
	if iterErr != nil {
		return nil, nil, iterErr
	}
	if closeErr != nil {
		return nil, nil, closeErr
	}
	return incarnations, names, nil
}

func scanRetiredBitmapPagesForVaults(r pebble.Reader, datasetID [16]byte, incarnations map[[16]byte][16]byte) (map[retiredPageKey]codec.RetiredBitmapPage, error) {
	out := make(map[retiredPageKey]codec.RetiredBitmapPage)
	for vid, incID := range incarnations {
		scope := prefix.Scope{DatasetID: datasetID, VaultID: vid, IncarnationID: incID}
		rng := prefix.VaultKindRange(prefix.VaultDerivedIndex, scope, prefix.KindIdxRetiredBitmapPage)
		it, err := r.NewIter(&pebble.IterOptions{
			LowerBound: rng.Lower,
			UpperBound: rng.Upper,
		})
		if err != nil {
			return nil, err
		}
		for it.First(); it.Valid(); it.Next() {
			k := it.Key()
			parsedScope, pageIdx, err := prefix.ParseRetiredBitmapPageKey(k)
			if err != nil {
				continue
			}
			page, err := codec.DecodeRetiredBitmapPage(it.Value())
			if err != nil {
				_ = it.Close()
				return nil, err
			}
			out[retiredPageKey{Scope: parsedScope, Page: pageIdx}] = page
		}
		iterErr := it.Error()
		closeErr := it.Close()
		if iterErr != nil {
			return nil, iterErr
		}
		if closeErr != nil {
			return nil, closeErr
		}
	}
	return out, nil
}

func scanMaxVectorSeqForVaults(r pebble.Reader, datasetID [16]byte, incarnations map[[16]byte][16]byte) (uint64, error) {
	var maxSeq uint64
	for vid, incID := range incarnations {
		scope := prefix.Scope{DatasetID: datasetID, VaultID: vid, IncarnationID: incID}
		rng := prefix.VaultKindRange(prefix.VaultDerivedIndex, scope, prefix.KindIdxOrderedVectorDelta)
		it, err := r.NewIter(&pebble.IterOptions{
			LowerBound: rng.Lower,
			UpperBound: rng.Upper,
		})
		if err != nil {
			return 0, err
		}
		for it.First(); it.Valid(); it.Next() {
			_, _, seq, _, err := prefix.ParseOrderedVectorDeltaKey(it.Key())
			if err != nil {
				continue
			}
			if seq > maxSeq {
				maxSeq = seq
			}
		}
		iterErr := it.Error()
		closeErr := it.Close()
		if iterErr != nil {
			return 0, iterErr
		}
		if closeErr != nil {
			return 0, closeErr
		}
	}
	return maxSeq, nil
}

func copyIDMap(m map[[16]byte][16]byte) map[[16]byte][16]byte {
	out := make(map[[16]byte][16]byte, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

func copyNameMap(m map[string][16]byte) map[string][16]byte {
	out := make(map[string][16]byte, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

func estimateReplicationBytes(e codec.ReplicationEntry) int64 {
	total := int64(unsafe.Sizeof(e))
	total = addSaturatingBytes(total, mulSaturatingBytes(int64(cap(e.Ops)), int64(unsafe.Sizeof(codec.ReplicationOp{}))))
	for _, op := range e.Ops {
		total = addSaturatingBytes(total, int64(cap(op.Key)))
		total = addSaturatingBytes(total, int64(cap(op.EndKey)))
		total = addSaturatingBytes(total, int64(cap(op.Value)))
	}
	return total
}

func estimateSnapshotHandleBytes(snap *VerifiedSnapshot) int64 {
	if snap == nil {
		return 0
	}
	total := int64(unsafe.Sizeof(*snap))
	total = addSaturatingBytes(total, int64(len(snap.path)))
	total = addSaturatingBytes(total, mulSaturatingBytes(int64(cap(snap.manifest.PrefixProofs)), int64(unsafe.Sizeof(codec.ReplicationChainProof{}))))
	return total
}

func joinFenceErr(primary, secondary error) error {
	if primary != nil && secondary != nil {
		return errors.Join(ErrStoreFenced, primary, secondary)
	}
	if primary != nil {
		return errors.Join(ErrStoreFenced, primary)
	}
	if secondary != nil {
		return errors.Join(ErrStoreFenced, secondary)
	}
	return ErrStoreFenced
}

func (s *Store) recordFatal(err error) {
	s.fenced.Store(true)
	if err != nil {
		e := err
		s.fatalErr.CompareAndSwap(nil, &e)
	}
}

func (s *Store) fencedError() error {
	if p := s.fatalErr.Load(); p != nil && *p != nil {
		return errors.Join(ErrStoreFenced, *p)
	}
	return ErrStoreFenced
}

type storeFenceSink struct {
	mu    sync.Mutex
	store *Store
	early error
}

func (f *storeFenceSink) attach(s *Store) {
	f.mu.Lock()
	f.store = s
	early := f.early
	f.mu.Unlock()
	if early != nil {
		s.recordFatal(early)
	}
}

func (f *storeFenceSink) err() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.early
}

func (f *storeFenceSink) record(err error) {
	if err == nil {
		return
	}
	f.mu.Lock()
	s := f.store
	if s == nil && f.early == nil {
		f.early = err
	}
	f.mu.Unlock()
	if s != nil {
		s.recordFatal(err)
	}
}

func (f *storeFenceSink) Infof(string, ...any)  {}
func (f *storeFenceSink) Errorf(string, ...any) {}
func (f *storeFenceSink) Fatalf(format string, args ...any) {
	f.record(fmt.Errorf(format, args...))
}
