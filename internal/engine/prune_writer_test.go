package engine

import (
	"context"
	"testing"
	"time"

	"github.com/scrypster/muninndb/internal/auth"
	"github.com/scrypster/muninndb/internal/storage"
	"github.com/scrypster/muninndb/internal/storage/v2bridge"
	"github.com/scrypster/muninndb/internal/transport/mbp"
	"github.com/scrypster/muninndb/internal/v2/policy"
	v2 "github.com/scrypster/muninndb/internal/v2/storage"
	"github.com/scrypster/muninndb/internal/v2/v2test"
	"github.com/stretchr/testify/require"
)

func pruneWriterEnv(t *testing.T, vault string, config *auth.PlasticityConfig) (*Engine, *v2bridge.Store, *v2test.Publisher) {
	t.Helper()
	db := v2test.New(t)
	publisher := &v2test.Publisher{Store: db}
	clock := policy.NewSystemClock()
	s := v2bridge.New(publisher, clock)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	a := auth.NewV2Store(db, clock)
	e := NewEngine(EngineConfig{Store: s, AuthStore: a})
	t.Cleanup(e.Stop)
	ws := s.VaultPrefix(vault)
	require.NoError(t, s.WriteVaultName(ws, vault))
	require.NoError(t, a.SetVaultConfig(auth.VaultConfig{Name: vault, Plasticity: config}))
	return e, s, publisher
}

func TestPruneVaultWriter(t *testing.T) {
	for _, change := range []string{"verify", "delete other", "archive", "cancel", "overload"} {
		t.Run(change, func(t *testing.T) {
			ctx, cancel := context.WithCancel(withMode(auth.ModeWrite))
			defer cancel()
			const vault = "sweep"
			e, s, publisher := pruneWriterEnv(t, vault, &auth.PlasticityConfig{MaxEngrams: ptr(1)})
			ws := s.VaultPrefix(vault)
			now := time.Date(2030, 1, 10, 0, 0, 0, 0, time.UTC)
			candidate, err := s.WriteEngram(ctx, ws, &storage.Engram{Concept: "decision", Content: "Purchase blue pens", CreatedAt: now.Add(-24 * time.Hour), MemoryType: storage.TypeDecision, Trust: storage.TrustInferred})
			require.NoError(t, err)
			other, err := s.WriteEngram(ctx, ws, &storage.Engram{Concept: "observation", Content: "Blue pens arrived", CreatedAt: now, Importance: .9})
			require.NoError(t, err)
			if change == "cancel" || change == "overload" {
				_, err = s.WriteEngram(ctx, ws, &storage.Engram{Concept: "receipt", Content: "Payment received", CreatedAt: now})
				require.NoError(t, err)
				publisher.AfterCommit = func() {
					if change == "cancel" {
						cancel()
					} else {
						publisher.BeforeSubmit = func() error { return v2.ErrOverloaded }
					}
				}
				n, err := e.pruneVaultAt(ctx, vault, now)
				if change == "cancel" {
					require.ErrorIs(t, err, context.Canceled)
				} else {
					require.ErrorIs(t, err, v2.ErrOverloaded)
				}
				require.EqualValues(t, 1, n)
				require.EqualValues(t, 2, s.GetVaultCount(t.Context(), ws))
				return
			}

			publisher.BeforeSubmit = func() error {
				publisher.BeforeSubmit = nil
				switch change {
				case "verify":
					return e.SetTrust(ctx, vault, candidate.String(), "verified")
				case "delete other":
					_, err := e.Forget(ctx, &mbp.ForgetRequest{Vault: vault, ID: other.String(), Hard: true})
					return err
				default:
					batch := s.NewBatch()
					if err := batch.UpdateEngramState(ctx, ws, candidate, storage.StateArchived); err != nil {
						return err
					}
					return batch.Commit()
				}
			}
			n, err := e.PruneVault(ctx, vault)
			require.NoError(t, err)
			require.Nil(t, publisher.BeforeSubmit)
			require.Zero(t, n)
			row, err := e.GetEngram(ctx, vault, candidate)
			require.NoError(t, err)
			switch change {
			case "verify":
				require.Equal(t, storage.TrustVerified, row.Trust)
			case "delete other":
				require.EqualValues(t, 1, s.GetVaultCount(ctx, ws))
			case "archive":
				require.Equal(t, storage.StateArchived, row.State)
			}
		})
	}
}

func TestPruneVaultLateImport(t *testing.T) {
	const vault = "sweep"
	now := time.Date(2030, 1, 10, 0, 0, 0, 0, time.UTC)
	cutoff := now.Add(-7 * 24 * time.Hour)
	for _, tc := range []struct {
		phase        string
		otherCreated time.Time
		wantPruned   int64
	}{
		{"retention", cutoff.Add(-24 * time.Hour), 1},
		{"capacity", cutoff, 0},
	} {
		t.Run(tc.phase, func(t *testing.T) {
			ctx := withMode(auth.ModeWrite)
			e, s, publisher := pruneWriterEnv(t, vault, &auth.PlasticityConfig{RetentionDays: ptr(float32(7)), MaxEngrams: ptr(1)})
			ws := s.VaultPrefix(vault)
			write := func(content string, at time.Time, importance float32) storage.ULID {
				t.Helper()
				id, err := s.WriteEngram(ctx, ws, &storage.Engram{Concept: "history", Content: content, CreatedAt: at, Importance: importance})
				require.NoError(t, err)
				return id
			}
			fresh := write("Current observation", now, .1)
			other := write("Earlier observation", tc.otherCreated, .9)
			publisher.BeforeSubmit = func() error {
				publisher.BeforeSubmit = nil
				if tc.phase == "capacity" {
					_, err := e.Forget(ctx, &mbp.ForgetRequest{Vault: vault, ID: other.String(), Hard: true})
					require.NoError(t, err)
				}
				write("Late import", cutoff.Add(-time.Microsecond), .9)
				return nil
			}
			for _, want := range []int64{tc.wantPruned, 1} {
				n, err := e.pruneVaultAt(ctx, vault, now)
				require.NoError(t, err)
				require.Equal(t, want, n)
				_, err = e.GetEngram(ctx, vault, fresh)
				require.NoError(t, err)
			}
			require.EqualValues(t, 1, s.GetVaultCount(ctx, ws))
		})
	}
}
