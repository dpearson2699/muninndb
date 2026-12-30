package consolidation

import (
	"context"
	"errors"
	"testing"

	"github.com/scrypster/muninndb/internal/storage"
)

type cancelDreamEngine struct {
	EngineInterface
	cancel context.CancelFunc
}

func (e cancelDreamEngine) Store() storage.EngineStore {
	return cancelDreamScan{e.EngineInterface.Store(), e.cancel}
}

type cancelDreamScan struct {
	storage.EngineStore
	cancel context.CancelFunc
}

func (s cancelDreamScan) ScanDedupEngrams(ctx context.Context, ws [8]byte, visit func(*storage.Engram) error) error {
	s.cancel()
	return s.EngineStore.ScanDedupEngrams(ctx, ws, visit)
}

func TestDreamOnceCancellationInLastVault(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	w, _ := writeDreamRows(t, "chosen", dreamRows(2))
	w.Engine = cancelDreamEngine{w.Engine, cancel}
	_, err := w.DreamOnce(ctx, DreamOpts{Scope: "chosen", DryRun: true})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected cancellation during final vault scan, got %v", err)
	}
}
