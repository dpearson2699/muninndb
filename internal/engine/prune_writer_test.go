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

func TestPruneVaultWriter(t *testing.T) {
	for _, change := range []string{"verify", "delete other", "archive", "cancel", "overload"} {
		t.Run(change, func(t *testing.T) {
			ctx, cancel := context.WithCancel(withMode(auth.ModeWrite))
			defer cancel()
			db := v2test.New(t)
			publisher := &v2test.Publisher{Store: db}
			clock := policy.NewSystemClock()
			s := v2bridge.New(publisher, clock)
			defer s.Close()
			a := auth.NewV2Store(db, clock)
			e := NewEngine(EngineConfig{Store: s, AuthStore: a})
			defer e.Stop()
			const vault = "sweep"
			ws := s.VaultPrefix(vault)
			require.NoError(t, s.WriteVaultName(ws, vault))
			require.NoError(t, a.SetVaultConfig(auth.VaultConfig{Name: vault, Plasticity: &auth.PlasticityConfig{MaxEngrams: ptr(1)}}))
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
