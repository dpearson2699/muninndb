package engine

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/scrypster/muninndb/internal/auth"
	"github.com/scrypster/muninndb/internal/engine/activation"
	"github.com/scrypster/muninndb/internal/index/fts"
	"github.com/scrypster/muninndb/internal/index/hnsw"
	"github.com/scrypster/muninndb/internal/storage"
	"github.com/scrypster/muninndb/internal/transport/mbp"
	"github.com/scrypster/muninndb/internal/v2/spaces"
	"github.com/stretchr/testify/require"
)

type spaceClock struct{ seconds atomic.Int64 }

func (c *spaceClock) Now() time.Time { return time.Unix(1800000000+c.seconds.Load(), 0) }

type spaceClient struct {
	prior   chan struct{}
	dim     int
	calls   atomic.Int64
	block   chan struct{}
	started chan struct{}
	once    sync.Once
}

func (c *spaceClient) Tokenize(t string) []string { return strings.Fields(t) }
func (c *spaceClient) Embed(ctx context.Context, texts []string) ([]float32, error) {
	if len(texts) == 160 {
		c.calls.Add(1)
	}
	out := make([]float32, len(texts)*c.dim)
	for i := range texts {
		if len(texts) == 160 {
			if i%2 == 0 {
				out[i*c.dim], out[(i+1)*c.dim-1] = 3, 4
			} else {
				out[i*c.dim], out[(i+1)*c.dim-1] = 4, 3
			}
		} else {
			if c.block != nil && strings.HasPrefix(texts[i], "orchard ") {
				c.once.Do(func() { close(c.started) })
				select {
				case <-c.block:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
			out[(i+1)*c.dim-1] = 1
		}
	}
	return out, nil
}

type passageClient struct{ *spaceClient }

func (p passageClient) Embed(ctx context.Context, texts []string) ([]float32, error) {
	if len(texts) != 160 {
		return p.spaceClient.Embed(ctx, texts)
	}
	p.calls.Add(1)
	if p.prior != nil {
		p.once.Do(func() { close(p.started) })
		select {
		case <-p.prior:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	out := make([]float32, len(texts)*p.dim)
	for i := range texts {
		out[(i+1)*p.dim-1] = 2
	}
	return out, nil
}

func openSpaceEngine(t *testing.T, dir, model string, c *spaceClient, clock *spaceClock, off bool) (*Engine, func()) {
	t.Helper()
	db, err := storage.OpenPebble(dir, nil)
	require.NoError(t, err)
	store := storage.NewPebbleStore(db, storage.PebbleStoreConfig{CacheSize: 128})
	index := fts.New(db)
	reg := hnsw.NewRegistry(db)
	spec := spaces.SpaceSpec{Provider: "test", EndpointID: "test", Model: model, Dim: c.dim, Revision: "1", Truncation: "256", Pooling: "cls", Quantization: "float32", Normalization: "l2"}
	e := NewEngine(EngineConfig{Store: store, AuthStore: auth.NewStore(db), FTSIndex: index, HNSWRegistry: reg, Embedder: c, ActivationEngine: activation.New(store, activation.NewFTSAdapter(index), activation.NewHNSWAdapter(reg), c), Spaces: &SpaceConfig{DB: db, Clock: clock, Spec: spec, Passage: passageClient{c}, CalibrationDisabled: off}})
	closeEngine := sync.OnceFunc(func() { e.Stop(); require.NoError(t, store.Close()) })
	t.Cleanup(closeEngine)
	return e, closeEngine
}

func spaceWait(t *testing.T, e *Engine, match func(SpaceStatus) bool) SpaceStatus {
	t.Helper()
	var status SpaceStatus
	require.Eventually(t, func() bool {
		var err error
		status, err = e.VaultSpaceStatus(t.Context(), "library")
		return err == nil && match(status)
	}, 5*time.Second, 5*time.Millisecond)
	return status
}

func TestLiveSpaceCalibrationAndRollback(t *testing.T) {
	dir := t.TempDir()
	clock := new(spaceClock)
	first := &spaceClient{dim: 2}
	e, stop := openSpaceEngine(t, dir, "custom", first, clock, false)
	ctx := t.Context()
	require.NoError(t, e.RegisterVaultName("library"))
	spaceWait(t, e, func(s SpaceStatus) bool { return s.Basis == "model_corpus_prior" })
	for i := range 63 {
		_, err := e.Write(ctx, &mbp.WriteRequest{Vault: "library", Concept: "orchard", Content: fmt.Sprintf("pear tree %d", i), Embedding: []float32{0, 1}})
		require.NoError(t, err)
	}
	e.WaitWriteTimeIdle()
	status, err := e.VaultSpaceStatus(ctx, "library")
	require.NoError(t, err)
	require.Equal(t, "model_corpus_prior", status.Basis)
	_, err = e.Write(ctx, &mbp.WriteRequest{Vault: "library", Concept: "orchard", Content: "pear tree 63", Embedding: []float32{0, 1}})
	require.NoError(t, err)
	spaceWait(t, e, func(s SpaceStatus) bool { return s.Basis == "vault_calibrated" })
	require.Equal(t, int64(2), first.calls.Load())
	stop()
	second := &spaceClient{dim: 3, block: make(chan struct{}), started: make(chan struct{})}
	e, stop = openSpaceEngine(t, dir, "custom-next", second, clock, false)
	select {
	case <-second.started:
	case <-time.After(5 * time.Second):
		t.Fatal("shadow did not start")
	}
	status, err = e.VaultSpaceStatus(ctx, "library")
	require.NoError(t, err)
	require.Equal(t, 2, status.Active.RawDim)
	require.Equal(t, 3, status.Shadow.RawDim)
	_, err = e.Write(ctx, &mbp.WriteRequest{Vault: "library", Concept: "orchard", Content: "quince blossom"})
	require.NoError(t, err)
	e.WaitWriteTimeIdle()
	req := &mbp.ActivateRequest{Vault: "library", Context: []string{"quince blossom"}, ReadOnly: true, IncludeWeak: true}
	res, err := e.Activate(ctx, req)
	require.NoError(t, err)
	require.Equal(t, "space_reembedding", res.SemanticDegradedReason)
	require.NotEmpty(t, res.Activations)
	require.Equal(t, "quince blossom", res.Activations[0].Content)
	require.Equal(t, "semantic_degraded", res.Activations[0].RelevanceBandBasis)
	close(second.block)
	status = spaceWait(t, e, func(s SpaceStatus) bool { return s.RollbackEligible && s.Basis == "vault_calibrated" })
	require.Equal(t, 3, status.Active.RawDim)
	require.Equal(t, 65, e.hnswRegistry.VaultVectors(e.store.ResolveVaultPrefix("library")))
	require.True(t, status.RollbackUntil.Equal(clock.Now().Add(24*time.Hour)))
	res, err = e.Activate(ctx, req)
	require.NoError(t, err)
	require.False(t, res.SemanticDegraded)
	require.NotEmpty(t, res.Activations)
	require.Equal(t, "quince blossom", res.Activations[0].Content)
	_, err = e.Write(ctx, &mbp.WriteRequest{Vault: "library", Concept: "orchard", Content: "lime blossom", Embedding: []float32{0, 0, 1}})
	require.NoError(t, err)
	stop()
	e, stop = openSpaceEngine(t, dir, "custom-next", &spaceClient{dim: 3}, clock, false)
	spaceWait(t, e, func(s SpaceStatus) bool {
		return s.RollbackEligible && !e.semantic.vault(e.store.ResolveVaultPrefix("library")).running.Load()
	})
	status, err = e.RollbackVaultSpace(ctx, "library")
	require.NoError(t, err)
	require.Equal(t, 2, status.Active.RawDim)
	require.Equal(t, 2, e.GetVaultEmbedDim(ctx, "library"))
	require.Equal(t, "vault_calibrated", status.Basis)
	stop()
	e, _ = openSpaceEngine(t, dir, "custom", &spaceClient{dim: 2}, clock, false)
	require.Eventually(t, func() bool {
		ws := e.store.ResolveVaultPrefix("library")
		return !e.semantic.vault(ws).running.Load() && e.hnswRegistry.VaultVectors(ws) == 66
	}, 5*time.Second, 5*time.Millisecond)
	clock.seconds.Add(86400)
	_, err = e.RollbackVaultSpace(ctx, "library")
	require.ErrorIs(t, err, spaces.ErrNoRollback)
}

func TestLiveCalibrationOptOut(t *testing.T) {
	c := &spaceClient{dim: 2}
	e, _ := openSpaceEngine(t, t.TempDir(), "unlisted", c, new(spaceClock), true)
	_, err := e.Write(t.Context(), &mbp.WriteRequest{Vault: "library", Concept: "orchard", Content: "blossom", Embedding: []float32{0, 1}})
	require.NoError(t, err)
	e.WaitWriteTimeIdle()
	spaceWait(t, e, func(s SpaceStatus) bool { return s.Calibration == "disabled" })
	for range 200 {
		res, err := e.Activate(t.Context(), &mbp.ActivateRequest{Vault: "library", Context: []string{"blossom"}, ReadOnly: true})
		require.NoError(t, err)
		require.NotEmpty(t, res.Activations)
		require.Equal(t, "uncalibrated", res.Activations[0].RelevanceBand)
		require.Equal(t, "calibration_disabled", res.Activations[0].RelevanceBandBasis)
	}
	require.Zero(t, c.calls.Load())
}

func TestLiveCalibrationLatePrior(t *testing.T) {
	client := &spaceClient{dim: 2, prior: make(chan struct{}), started: make(chan struct{})}
	e, _ := openSpaceEngine(t, t.TempDir(), "unlisted", client, new(spaceClock), false)
	ctx := t.Context()
	write := func(i int) {
		_, err := e.Write(ctx, &mbp.WriteRequest{Vault: "library", Concept: "orchard", Content: fmt.Sprintf("quince blossom %d", i), Embedding: []float32{0, 1}})
		require.NoError(t, err)
	}
	for i := range 63 {
		write(i)
	}
	e.WaitWriteTimeIdle()
	select {
	case <-client.started:
	case <-time.After(5 * time.Second):
		t.Fatal("prior did not start")
	}
	res, err := e.Activate(ctx, &mbp.ActivateRequest{Vault: "library", Context: []string{"quince"}, ReadOnly: true})
	require.NoError(t, err)
	require.NotEmpty(t, res.Activations)
	require.Equal(t, "calibration_pending", res.Activations[0].RelevanceBandBasis)
	write(63)
	spaceWait(t, e, func(s SpaceStatus) bool { return s.Basis == "vault_calibrated" })
	close(client.prior)
	v := e.semantic.vault(e.store.ResolveVaultPrefix("library"))
	require.Eventually(t, func() bool {
		idle := true
		v.probes.Range(func(_, _ any) bool { idle = false; return false })
		return idle
	}, 5*time.Second, 5*time.Millisecond)
	status, err := e.VaultSpaceStatus(ctx, "library")
	require.NoError(t, err)
	require.Equal(t, "vault_calibrated", status.Basis)
	require.Equal(t, int64(2), client.calls.Load())
}

func TestLiveSpaceOperatorRefresh(t *testing.T) {
	client := &spaceClient{dim: 2, block: make(chan struct{}), started: make(chan struct{})}
	e, _ := openSpaceEngine(t, t.TempDir(), "custom", client, new(spaceClock), false)
	ctx := t.Context()
	require.NoError(t, e.RegisterVaultName("library"))
	initial := spaceWait(t, e, func(s SpaceStatus) bool { return s.Basis == "model_corpus_prior" })
	caller, err := e.Write(ctx, &mbp.WriteRequest{Vault: "library", Concept: "orchard", Content: "apricot blossom", Embedding: []float32{1, 0}})
	require.NoError(t, err)
	_, err = e.Write(ctx, &mbp.WriteRequest{Vault: "library", Concept: "orchard", Content: "quince blossom"})
	require.NoError(t, err)
	e.WaitWriteTimeIdle()
	ws := e.store.ResolveVaultPrefix("library")
	require.Eventually(t, func() bool { return !e.semantic.vault(ws).running.Load() }, 5*time.Second, 5*time.Millisecond)
	_, err = e.StartReembedVault(ctx, "library", "different")
	require.ErrorIs(t, err, ErrInvalidArgument)
	job, err := e.StartReembedVault(ctx, "library", "custom")
	require.NoError(t, err)
	select {
	case <-client.started:
	case <-time.After(5 * time.Second):
		t.Fatal("refresh did not start")
	}
	status, err := e.VaultSpaceStatus(ctx, "library")
	require.NoError(t, err)
	require.Equal(t, initial.Active, status.Active)
	require.NotNil(t, status.Shadow)
	require.Equal(t, 1, status.Completed)
	res, err := e.Activate(ctx, &mbp.ActivateRequest{Vault: "library", Context: []string{"apricot"}, ReadOnly: true, IncludeWeak: true})
	require.NoError(t, err)
	require.False(t, res.SemanticDegraded)
	require.NotEmpty(t, res.Activations)
	require.Equal(t, caller.ID, res.Activations[0].ID)
	close(client.block)
	snapshot := waitForJob(t, e, job.ID, 5*time.Second).Snapshot()
	require.Empty(t, snapshot.Error)
	status, err = e.VaultSpaceStatus(ctx, "library")
	require.NoError(t, err)
	require.Equal(t, initial.Active, status.Previous)
	require.Equal(t, 2, e.hnswRegistry.VaultVectors(ws))
	id, err := storage.ParseULID(caller.ID)
	require.NoError(t, err)
	vec, err := e.store.GetEmbedding(ctx, ws, id)
	require.NoError(t, err)
	require.InDeltaSlice(t, []float32{1, 0}, vec, 0.01)
}
