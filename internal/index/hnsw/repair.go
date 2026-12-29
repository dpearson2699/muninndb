package hnsw

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"
)

type RebuildStatus struct {
	State            string    `json:"state"`
	Kind             string    `json:"kind"`
	Vectors          int       `json:"vectors"`
	ClosedNodes      int       `json:"closed_nodes"`      // at load
	UnreachableNodes int       `json:"unreachable_nodes"` // at load
	Done             int       `json:"done"`              // vectors re-inserted so far
	Total            int       `json:"total"`             // vectors to re-insert
	ReplayedInserts  int       `json:"replayed_inserts"`  // inserts that landed during the repair
	EscapeEdges      int       `json:"escape_edges"`      // edges added to make the result navigable (see ensureNavigable)
	StartedAt        time.Time `json:"started_at"`
	DurationSeconds  float64   `json:"duration_seconds,omitempty"`
	Error            string    `json:"error,omitempty"`
}

type repairState struct {
	mu       sync.Mutex
	status   *RebuildStatus
	cancel   context.CancelFunc
	ctx      context.Context // the running repair's context (tests observe cancellation)
	done     chan struct{}
	progress atomic.Int64
}

func (idx *Index) RebuildStatus() *RebuildStatus {
	idx.repair.mu.Lock()
	defer idx.repair.mu.Unlock()
	if idx.repair.status == nil {
		return nil
	}
	s := *idx.repair.status
	if s.State == "running" {
		s.Done = int(idx.repair.progress.Load())
		s.DurationSeconds = time.Since(s.StartedAt).Seconds()
	}
	return &s
}

func (idx *Index) setRepairStatus(f func(s *RebuildStatus)) {
	idx.repair.mu.Lock()
	defer idx.repair.mu.Unlock()
	if idx.repair.status == nil {
		idx.repair.status = &RebuildStatus{}
	}
	f(idx.repair.status)
}

func (idx *Index) stopRepair() {
	idx.repair.mu.Lock()
	cancel, done := idx.repair.cancel, idx.repair.done
	idx.repair.mu.Unlock()
	if cancel != nil {
		cancel()
		<-done
	}
}

func (idx *Index) waitRepair() {
	idx.repair.mu.Lock()
	done := idx.repair.done
	idx.repair.mu.Unlock()
	if done != nil {
		<-done
	}
}

func (idx *Index) deferred() {
	idx.setRepairStatus(func(s *RebuildStatus) {
		*s = RebuildStatus{State: "deferred", Kind: "full", Vectors: idx.count, Error: ErrMemoryBudget.Error()}
	})
}

func (idx *Index) startRepair() error {
	if idx.closed {
		return errors.New("hnsw: index is closing")
	}
	if idx.diskOnly {
		idx.deferred()
		return nil
	}
	if idx.running {
		return ErrRebuildInProgress
	}
	if idx.count == 0 || small(idx.count, idx.dim) && !idx.forceGraph && !idx.legacy {
		return nil
	}
	idx.running = true
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	idx.repair.mu.Lock()
	idx.repair.cancel, idx.repair.ctx, idx.repair.done = cancel, ctx, done
	idx.repair.status = &RebuildStatus{State: "queued", Kind: "full", Vectors: idx.count}
	idx.repair.mu.Unlock()
	go func() {
		defer cancel()
		defer close(done)
		for {
			release, err := acquireBuilder(ctx, spaceKey{vault: idx.ws})
			if err != nil {
				idx.setRepairStatus(func(s *RebuildStatus) { s.State = "cancelled" })
			} else {
				idx.rebuild(ctx)
				release()
			}
			idx.mu.Lock()
			if ctx.Err() != nil || idx.closed || idx.RebuildStatus().State != "done" || !idx.needsBuild() {
				if idx.diskOnly {
					idx.releaseImage()
					idx.deferred()
				}
				idx.running = false
				idx.mu.Unlock()
				return
			}
			idx.mu.Unlock()
		}
	}()
	return nil
}

func (idx *Index) stage(name string) {
	if idx.hook != nil {
		idx.hook(name)
	}
}

func (idx *Index) rebuild(ctx context.Context) {
	idx.mu.Lock()
	if idx.diskOnly {
		idx.deferred()
		idx.mu.Unlock()
		return
	}
	staging := idx.budget.reserve(stagingBytes(idx.count, idx.dim))
	if staging == nil {
		idx.deferred()
		idx.mu.Unlock()
		return
	}
	v := idx.current()
	idx.pending = &overlay{}
	idx.mu.Unlock()
	start := time.Now()
	idx.repair.progress.Store(0)
	idx.setRepairStatus(func(s *RebuildStatus) {
		*s = RebuildStatus{State: "running", Kind: "full", Vectors: v.count, Total: v.count, StartedAt: start}
	})
	p := Params{Space: idx.ws, EfConstruction: idx.efConstruction, ForceGraphForTest: idx.forceGraph}
	g, err := build(ctx, v.snapshot(), p, true, idx.legacy, &idx.repair.progress)
	if err == nil {
		idx.stage("built")
		idx.stage("precommit")
		err = ctx.Err()
		if err == nil && idx.persist && len(g.levels) > 0 {
			err = idx.persistGraph(ctx, g)
		}
	}
	state := "done"
	replayed, escapes := 0, 0
	if err != nil {
		staging.release()
		state = "failed"
		if errors.Is(err, context.Canceled) {
			state = "cancelled"
		}
		idx.mu.Lock()
		idx.pending = nil
		idx.mu.Unlock()
	} else {
		idx.stage("committed")
		idx.mu.Lock()
		next := *idx.pending
		idx.pending = nil
		replayed, escapes = next.size, g.escapes
		staging.grow(g.bytes() - staging.bytes)
		idx.hold.bytes -= next.bytes
		staging.bytes += next.bytes
		idx.hold.release()
		idx.hold = staging
		idx.base.Store(g)
		idx.delta = next
		idx.mu.Unlock()
		idx.stage("published")
	}
	idx.setRepairStatus(func(s *RebuildStatus) {
		s.State = state
		s.DurationSeconds = time.Since(start).Seconds()
		s.Done = int(idx.repair.progress.Load())
		s.EscapeEdges = escapes
		s.ReplayedInserts = replayed
		if err != nil {
			s.Error = err.Error()
		}
	})
}
