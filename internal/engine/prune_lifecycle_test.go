package engine

import (
	"bytes"
	"fmt"
	"testing"
	"time"

	"github.com/scrypster/muninndb/internal/auth"
	"github.com/scrypster/muninndb/internal/storage"
	"github.com/scrypster/muninndb/internal/transport/mbp"
	"github.com/stretchr/testify/require"
)

func TestPruneWorkerKeepsConsolidatedResult(t *testing.T) {
	e, a, s, done := testEnvWithAuth(t)
	defer done()
	ctx := t.Context()
	h := &versionHeadHarness{t: t, eng: e, ctx: ctx, ws: s.VaultPrefix("default")}
	_, _, merged := seedConsolidation(h)
	e.WaitWriteTimeIdle()
	readOnly := func(req *mbp.ActivateRequest) { req.ReadOnly = true }
	require.Equal(t, []string{merged}, ids(h.recall(retentionQuery, readOnly)))

	require.NoError(t, a.SetVaultConfig(auth.VaultConfig{Name: "default", Plasticity: &auth.PlasticityConfig{MaxEngrams: ptr(1)}}))
	names, err := e.ListVaults(ctx)
	require.NoError(t, err)
	require.Contains(t, names, "default")
	e.pruneVaults(ctx, names, time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC))
	require.Equal(t, []string{merged}, ids(h.recall(retentionQuery, readOnly)))
	stats, err := e.Stat(ctx, &mbp.StatRequest{Vault: "default"})
	require.NoError(t, err)
	require.EqualValues(t, 3, stats.EngramCount)
}

func TestPruneVaultPastProtectedPrefix(t *testing.T) {
	e, a, s, done := testEnvWithAuth(t)
	defer done()
	ctx := t.Context()
	const vault = "default"
	from := time.Date(2010, 1, 1, 0, 0, 0, 0, time.UTC)
	until := from.Add(24 * time.Hour)
	expired, err := e.Write(ctx, &mbp.WriteRequest{Vault: vault, Concept: "telemetry", Content: "Telemetry rows older than ninety days are purged nightly by the vacuum sweeper.", Importance: ptr(float32(.7)), ValidFrom: &from, ValidUntil: &until})
	require.NoError(t, err)
	_, err = e.Write(ctx, &mbp.WriteRequest{Vault: vault, Concept: "decision", Content: "Purchase blue pens", Importance: ptr(float32(.9))})
	require.NoError(t, err)
	h := &versionHeadHarness{t: t, eng: e, ctx: ctx, ws: s.VaultPrefix(vault)}
	noise, err := s.WriteEngram(ctx, h.ws, &storage.Engram{Concept: "foam", Content: "Porous polyurethane padding", Relevance: 1})
	require.NoError(t, err)
	e.WaitWriteTimeIdle()
	require.NoError(t, a.SetVaultConfig(auth.VaultConfig{Name: vault, Plasticity: &auth.PlasticityConfig{MaxEngrams: ptr(2)}}))
	n, err := e.PruneVault(ctx, vault)
	require.NoError(t, err)
	require.EqualValues(t, 1, n)
	_, err = e.GetEngram(ctx, vault, noise)
	require.ErrorIs(t, err, storage.ErrNotFound)
	readOnly := func(req *mbp.ActivateRequest) { req.ReadOnly = true }
	require.Nil(t, itemByID(h.recall(retentionQuery, readOnly), expired.ID))
	then := h.recall(retentionQuery, readOnly, func(req *mbp.ActivateRequest) { req.AsOf = &from })
	require.NotNil(t, itemByID(then, expired.ID))
}

func TestPruneVaultRetentionBeforeCapacity(t *testing.T) {
	e, a, s, done := testEnvWithAuth(t)
	defer done()
	ctx := t.Context()
	const vault = "retention"
	ws := s.VaultPrefix(vault)
	require.NoError(t, s.WriteVaultName(ws, vault))
	now := time.Date(2030, 1, 10, 0, 0, 0, 0, time.UTC)
	cutoff := now.Add(-7 * 24 * time.Hour)
	write := func(at time.Time, importance float32) storage.ULID {
		t.Helper()
		id, err := s.WriteEngram(ctx, ws, &storage.Engram{Concept: "history", Content: at.String(), CreatedAt: at, Importance: importance})
		require.NoError(t, err)
		return id
	}
	old := write(cutoff.Add(-time.Microsecond), .9)
	exact := write(cutoff, .9)
	after := write(cutoff.Add(time.Microsecond), .9)
	fresh := write(now, .1)
	require.NoError(t, a.SetVaultConfig(auth.VaultConfig{Name: vault, Plasticity: &auth.PlasticityConfig{Preset: "working", MaxEngrams: ptr(3)}}))
	n, err := e.pruneVaultAt(ctx, vault, now)
	require.NoError(t, err)
	require.EqualValues(t, 1, n)
	_, err = e.GetEngram(ctx, vault, old)
	require.ErrorIs(t, err, storage.ErrNotFound)
	for _, id := range []storage.ULID{exact, after, fresh} {
		_, err := e.GetEngram(ctx, vault, id)
		require.NoError(t, err)
	}

	write(now.Add(-time.Hour), .9)
	n, err = e.pruneVaultAt(ctx, vault, now)
	require.NoError(t, err)
	require.EqualValues(t, 1, n)
	_, err = e.GetEngram(ctx, vault, fresh)
	require.ErrorIs(t, err, storage.ErrNotFound)
}

func TestPruneVaultLongRetention(t *testing.T) {
	e, a, s, done := testEnvWithAuth(t)
	defer done()
	ctx := t.Context()
	const vault = "archive"
	ws := s.VaultPrefix(vault)
	require.NoError(t, s.WriteVaultName(ws, vault))
	now := time.Date(2030, 1, 10, 0, 0, 0, 0, time.UTC)
	cutoff := now.AddDate(0, 0, -120000).Add(-12 * time.Hour)
	write := func(content string, at time.Time) storage.ULID {
		t.Helper()
		id, err := s.WriteEngram(ctx, ws, &storage.Engram{Concept: "history", Content: content, CreatedAt: at})
		require.NoError(t, err)
		return id
	}
	older := write("Library founded", cutoff.Add(-time.Microsecond))
	exact := write("Library opened", cutoff)
	prune := func(days float32, want int64) {
		t.Helper()
		require.NoError(t, a.SetVaultConfig(auth.VaultConfig{Name: vault, Plasticity: &auth.PlasticityConfig{RetentionDays: &days}}))
		n, err := e.pruneVaultAt(ctx, vault, now)
		require.NoError(t, err)
		require.Equal(t, want, n)
		_, err = e.GetEngram(ctx, vault, exact)
		require.NoError(t, err)
	}
	prune(150000, 0)
	prune(120000.5, 1)
	_, err := e.GetEngram(ctx, vault, older)
	require.ErrorIs(t, err, storage.ErrNotFound)
}

func TestPruneVaultDefersCapacityUntilRetentionDrains(t *testing.T) {
	e, a, s, done := testEnvWithAuth(t)
	defer done()
	ctx := t.Context()
	const vault = "mass"
	ws := s.VaultPrefix(vault)
	require.NoError(t, s.WriteVaultName(ws, vault))
	now := time.Date(2030, 1, 10, 0, 0, 0, 0, time.UTC)
	items := make([]storage.EngramBatchItem, 1000)
	for i := range items {
		items[i] = storage.EngramBatchItem{WSPrefix: ws, Engram: &storage.Engram{Concept: "history", Content: fmt.Sprintf("Event %d", i), CreatedAt: now.Add(-9*24*time.Hour + time.Duration(i)*time.Second), Importance: .9}}
	}
	_, errs := s.WriteEngramBatch(ctx, items)
	for _, err := range errs {
		require.NoError(t, err)
	}
	fresh, err := s.WriteEngram(ctx, ws, &storage.Engram{Concept: "fresh", Content: "current observation", CreatedAt: now, Importance: .1})
	require.NoError(t, err)
	require.NoError(t, a.SetVaultConfig(auth.VaultConfig{Name: vault, Plasticity: &auth.PlasticityConfig{Preset: "working", MaxEngrams: ptr(1)}}))
	for _, remaining := range []int{501, 1} {
		n, err := e.pruneVaultAt(ctx, vault, now)
		require.NoError(t, err)
		require.EqualValues(t, 500, n)
		require.EqualValues(t, remaining, s.GetVaultCount(ctx, ws))
		_, err = e.GetEngram(ctx, vault, fresh)
		require.NoError(t, err)
	}
}

func TestPruneVaultUsesResetImportCreationTime(t *testing.T) {
	e, a, s, done := testEnvWithAuth(t)
	defer done()
	ctx := t.Context()
	const src = "source"
	const dst = "destination"
	ws := s.VaultPrefix(src)
	require.NoError(t, s.WriteVaultName(ws, src))
	old := time.Date(2001, 1, 1, 0, 0, 0, 0, time.UTC)
	id, err := s.WriteEngram(ctx, ws, &storage.Engram{Concept: "alloy", Content: "Copper is used in alloy production", CreatedAt: old, Importance: .95})
	require.NoError(t, err)
	var buf bytes.Buffer
	_, err = e.ExportVault(ctx, src, "", 0, false, &buf)
	require.NoError(t, err)
	job, err := e.StartImport(ctx, dst, "", 0, true, &buf)
	require.NoError(t, err)
	finished := waitForJob(t, e, job.ID, 10*time.Second)
	require.Equal(t, "done", string(finished.GetStatus()), finished.GetErr())
	imported, err := e.GetEngram(ctx, dst, id)
	require.NoError(t, err)
	require.True(t, imported.CreatedAt.After(old.Add(7*24*time.Hour)))
	require.NoError(t, a.SetVaultConfig(auth.VaultConfig{Name: dst, Plasticity: &auth.PlasticityConfig{Preset: "working"}}))
	n, err := e.pruneVaultAt(ctx, dst, imported.CreatedAt.Add(time.Hour))
	require.NoError(t, err)
	require.EqualValues(t, 0, n)
	_, err = e.GetEngram(ctx, dst, id)
	require.NoError(t, err)
}
