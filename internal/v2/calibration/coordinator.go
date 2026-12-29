package calibration

import (
	"context"
	"errors"
	"iter"
	"slices"
	"sync"
)

type Lane uint8

const (
	Offline Lane = iota
	StandaloneBackground
	CortexBackground
)

type BackgroundProvider interface {
	AwaitPermit(context.Context, Profile, uint64) error
	EmbedQueries(context.Context, Profile, uint64, []string) ([][]float32, error)
	EmbedPassages(context.Context, Profile, uint64, []string) ([][]float32, error)
}

type Store interface {
	Heads(context.Context, Target) iter.Seq2[Head, error]
	Update(context.Context, Target, func(current Target, policy Policy, previous Snapshot) (Snapshot, bool)) error
}

type probeKey struct {
	SpaceID      [32]byte
	CorpusSHA256 [32]byte
	Version      int
}

type probe struct {
	done  chan struct{}
	stats Stats
	err   error
}

type generationCache struct {
	generation uint64
	dim        int
	queries    []vector
	prior      *probe
}

type Coordinator struct {
	lane     Lane
	store    Store
	provider BackgroundProvider
	corpus   *Corpus
	mu       sync.Mutex
	cache    map[probeKey]*generationCache
}

func NewCoordinator(lane Lane, store Store, provider BackgroundProvider, corpus *Corpus) (*Coordinator, error) {
	if store == nil || provider == nil || corpus == nil || len(corpus.texts) != 160 {
		return nil, errors.New("calibration requires a store, provider and verified corpus")
	}
	return &Coordinator{lane: lane, store: store, provider: provider, corpus: corpus, cache: make(map[probeKey]*generationCache)}, nil
}

func (c *Coordinator) Schedule(ctx context.Context, target Target, p Policy) <-chan error {
	done := make(chan error, 1)
	floor, err := Resolve(target, p, Snapshot{}, Pending)
	if err != nil || floor.Basis != NoModelBaseline || (c.lane != StandaloneBackground && c.lane != CortexBackground) {
		done <- err
		close(done)
		return done
	}
	enabled := p.priorEnabled()
	go func() {
		defer close(done)
		done <- c.run(ctx, target, enabled)
	}()
	return done
}

func (c *Coordinator) generation(t Target) (*generationCache, error) {
	key := probeKey{t.Profile.SpaceID, c.corpus.digest, estimatorVersion}
	c.mu.Lock()
	defer c.mu.Unlock()
	entry := c.cache[key]
	if entry == nil || entry.generation < t.ProviderGen {
		entry = &generationCache{generation: t.ProviderGen, dim: t.Profile.Dim}
		c.cache[key] = entry
	}
	if entry.generation != t.ProviderGen || entry.dim != t.Profile.Dim {
		return nil, errors.New("stale provider generation or inconsistent space dimension")
	}
	return entry, nil
}

func (c *Coordinator) run(ctx context.Context, target Target, enabled bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	heads := make(sample, 0, maxHeads)
	seen := make(map[string]bool)
	for h, err := range c.store.Heads(ctx, target) {
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		heads.consider(h, target.Profile, seen)
	}
	if len(heads) < minHeads && !enabled {
		return nil
	}
	cache, err := c.generation(target)
	if err != nil {
		return err
	}
	if len(heads) >= minHeads {
		queries, err := c.publicQueries(ctx, target, cache)
		if err != nil {
			return err
		}
		stats, err := c.corpus.vault(queries, heads)
		if err == nil {
			return c.save(ctx, target, VaultCalibrated, stats)
		}
		if !enabled || !errors.Is(err, ErrInconclusive) {
			return err
		}
	}
	stats, err := c.sharedPrior(ctx, target, cache)
	if err != nil {
		return err
	}
	return c.save(ctx, target, ModelCorpusPrior, stats)
}

func (c *Coordinator) save(ctx context.Context, target Target, basis Basis, stats Stats) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	next := Snapshot{target, c.corpus.digest, estimatorVersion, basis, stats}
	return c.store.Update(ctx, target, func(current Target, p Policy, previous Snapshot) (Snapshot, bool) {
		if !next.valid(current) || p.SemanticFloor != nil || current.Profile.bundled() {
			return previous, false
		}
		if basis == ModelCorpusPrior && (!p.priorEnabled() || previous.valid(current) && previous.Basis == VaultCalibrated) {
			return previous, false
		}
		return next, true
	})
}

func (c *Coordinator) sharedPrior(ctx context.Context, t Target, cache *generationCache) (Stats, error) {
	c.mu.Lock()
	if existing := cache.prior; existing != nil {
		c.mu.Unlock()
		select {
		case <-ctx.Done():
			return Stats{}, ctx.Err()
		case <-existing.done:
			return existing.stats, existing.err
		}
	}
	active := &probe{done: make(chan struct{})}
	cache.prior = active
	c.mu.Unlock()

	active.stats, active.err = c.measurePrior(ctx, t, cache)
	c.mu.Lock()
	if active.err != nil {
		cache.prior = nil
	}
	close(active.done)
	c.mu.Unlock()
	return active.stats, active.err
}

func (c *Coordinator) measurePrior(ctx context.Context, t Target, cache *generationCache) (Stats, error) {
	queries, err := c.publicQueries(ctx, t, cache)
	if err != nil {
		return Stats{}, err
	}
	passages, err := c.embed(ctx, t, c.provider.EmbedPassages)
	if err != nil {
		return Stats{}, err
	}
	return c.corpus.prior(queries, passages)
}

func (c *Coordinator) publicQueries(ctx context.Context, t Target, cache *generationCache) ([]vector, error) {
	c.mu.Lock()
	cached := cache.queries
	c.mu.Unlock()
	if cached != nil {
		return cached, nil
	}
	queries, err := c.embed(ctx, t, c.provider.EmbedQueries)
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	cache.queries = queries
	c.mu.Unlock()
	return queries, nil
}

type embedBatch func(context.Context, Profile, uint64, []string) ([][]float32, error)

func (c *Coordinator) embed(ctx context.Context, t Target, embed embedBatch) ([]vector, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := c.provider.AwaitPermit(ctx, t.Profile, t.ProviderGen); err != nil {
		return nil, err
	}
	values, err := embed(ctx, t.Profile, t.ProviderGen, slices.Clone(c.corpus.texts))
	if err != nil {
		return nil, err
	}
	if len(values) != len(c.corpus.texts) {
		return nil, errors.New("incomplete public probe response")
	}
	vectors := make([]vector, len(values))
	for i, v := range values {
		length := norm(v, t.Profile.Dim)
		if length == 0 {
			return nil, errors.New("invalid public probe vector")
		}
		vectors[i] = vector{slices.Clone(v), length}
	}
	return vectors, nil
}
