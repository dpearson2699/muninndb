package hnsw

import (
	"errors"
	"sync"
	"sync/atomic"
)

var ErrMemoryBudget = errors.New("hnsw: resident memory budget exceeded")

func NewMemoryBudget(maxBytes int64) *MemoryBudget {
	budget := &MemoryBudget{}
	budget.maxBytes.Store(maxBytes)
	return budget
}

func (b *MemoryBudget) ResidentBytes() int64 { return b.resident.Load() }

func (r *reservation) pin() bool {
	for {
		refs := r.refs.Load()
		if refs == 0 {
			return false
		}
		if r.refs.CompareAndSwap(refs, refs+1) {
			return true
		}
	}
}

type MemoryBudget struct {
	maxBytes atomic.Int64
	resident atomic.Int64
	mu       sync.Mutex
	builds   int
	idle     chan struct{}
}

func (b *MemoryBudget) reserveBuild(n int64) *reservation {
	b.mu.Lock()
	defer b.mu.Unlock()
	r := b.reserve(n)
	if r != nil {
		if b.builds == 0 {
			b.idle = make(chan struct{})
		}
		b.builds++
	}
	return r
}

func (b *MemoryBudget) finishBuild() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.builds--
	if b.builds == 0 {
		close(b.idle)
		b.idle = nil
	}
}

func (b *MemoryBudget) buildsDone() <-chan struct{} {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.idle
}

type reservation struct {
	budget *MemoryBudget
	bytes  int64
	refs   atomic.Int64
}

func (b *MemoryBudget) reserve(n int64) *reservation {
	r := &reservation{budget: b}
	if !r.grow(n) {
		return nil
	}
	r.refs.Store(1)
	return r
}

func (r *reservation) grow(n int64) bool {
	b := r.budget
	for {
		used, limit := b.resident.Load(), b.maxBytes.Load()
		if n > 0 && limit > 0 && n > limit-used {
			return false
		}
		if b.resident.CompareAndSwap(used, used+n) {
			r.bytes += n
			return true
		}
	}
}

func (r *reservation) release() {
	if r.refs.Add(-1) == 0 {
		r.budget.resident.Add(-r.bytes)
	}
}

func flatBytes(n, d int) int64 { return int64(n) * (int64(d)*4 + 80) }

func (g *GraphImage) bytes() int64 {
	return flatBytes(cap(g.ids), g.dim) + int64(cap(g.edges))*4 + int64(cap(g.levels)) + int64(cap(g.offsets))*8
}

const maxCachedPairsN = 4096

func stagingBytes(n, d int) int64 {
	size := flatBytes(n, d) + int64(n)*2048
	if n <= maxCachedPairsN {
		size += int64(n*(n-1)) * 2
	}
	return size
}
