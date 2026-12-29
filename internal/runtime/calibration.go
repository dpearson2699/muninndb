package runtime

import (
	"context"
	"encoding/hex"
	"errors"
	"iter"
	"maps"

	"github.com/cockroachdb/pebble"
	"github.com/scrypster/muninndb/internal/provider"
	"github.com/scrypster/muninndb/internal/v2/calibration"
	"github.com/scrypster/muninndb/internal/v2/codec"
	"github.com/scrypster/muninndb/internal/v2/policy"
	"github.com/scrypster/muninndb/internal/v2/prefix"
	"github.com/scrypster/muninndb/internal/v2/spaces"
	"github.com/scrypster/muninndb/internal/v2/storage"
	"github.com/scrypster/muninndb/internal/v2/work"
)

type EmbedBatch func(context.Context, []string) ([][]float32, error)
type Backend struct {
	Manager           *provider.Manager
	Queries, Passages EmbedBatch
}

type CalibrationAdapter struct {
	runtime     *Runtime
	metadata    metadataStore
	backends    map[spaces.SpaceID]Backend
	bundled     spaces.SpaceID
	coordinator *calibration.Coordinator
}

func newCalibration(r *Runtime, c Config, metadata metadataStore) (*CalibrationAdapter, error) {
	a := &CalibrationAdapter{runtime: r, metadata: metadata, backends: maps.Clone(c.Providers)}
	if c.BundledBGE != nil {
		id, err := c.BundledBGE.ID()
		if err != nil || c.BundledBGE.Model != "bge-small-en-v1.5" || c.BundledBGE.Dim != 384 {
			return nil, errors.New("invalid bundled BGE space")
		}
		a.bundled = id
	}
	for id, b := range a.backends {
		if id == (spaces.SpaceID{}) || b.Manager == nil || b.Queries == nil || b.Passages == nil {
			return nil, errors.New("incomplete calibration backend")
		}
		r.managers[b.Manager] = true
	}
	if len(a.backends) > 0 {
		lane := calibration.StandaloneBackground
		if r.Replication != nil {
			lane = calibration.CortexBackground
		}
		var err error
		a.coordinator, err = calibration.NewCoordinator(lane, a, a, c.Corpus)
		if err != nil {
			return nil, err
		}
	}
	return a, nil
}

func (a *CalibrationAdapter) profile(s spaces.SpaceSpec) (calibration.Profile, error) {
	id, err := s.ID()
	return calibration.Profile{SpaceID: id, Dim: s.Dim, BundledBGEID: a.bundled}, err
}

func (a *CalibrationAdapter) Twin(s spaces.SpaceSpec, override *float64, writes []calibration.OrdinaryWrite) (calibration.TwinThreshold, error) {
	p, err := a.profile(s)
	if err != nil {
		return calibration.TwinThreshold{}, err
	}
	return calibration.ResolveTwin(p, override, writes), nil
}

func (a *CalibrationAdapter) checkAuthority() error {
	if a.runtime.Replication != nil {
		_, err := a.runtime.Replication.node.Authority()
		return err
	}
	return nil
}

func (a *CalibrationAdapter) AwaitPermit(ctx context.Context, p calibration.Profile, gen uint64) error {
	if err := a.checkAuthority(); err != nil {
		return err
	}
	m := a.backends[p.SpaceID].Manager
	if m == nil || m.ConfigGeneration() != gen {
		return storage.ErrConflict
	}
	_, _, cancel, err := m.Admit(ctx)
	if err == nil {
		cancel()
	}
	return err
}

func (b Backend) embed(ctx context.Context, gen uint64, texts []string, fn EmbedBatch, item string) ([][]float32, error) {
	m := b.Manager
	if m == nil {
		return nil, storage.ErrNotFound
	}
	epoch, run, cancel, err := m.Admit(ctx)
	if err != nil {
		return nil, err
	}
	defer cancel()
	if epoch.ConfigGen != gen {
		return nil, storage.ErrConflict
	}
	vectors, err := fn(run, texts)
	if err != nil {
		if _, observed := provider.ObservedBy(err, m); !observed && run.Err() == nil {
			m.ObserveItemError(ctx, epoch, item, err)
		}
		return nil, err
	}
	if run.Err() != nil {
		return nil, run.Err()
	}
	if m.AdmissionEpoch() != epoch {
		return nil, storage.ErrConflict
	}
	m.RecordSuccess(epoch)
	return vectors, nil
}

func (a *CalibrationAdapter) EmbedQueries(ctx context.Context, p calibration.Profile, gen uint64, texts []string) ([][]float32, error) {
	b := a.backends[p.SpaceID]
	return b.embed(ctx, gen, texts, b.Queries, "calibration")
}
func (a *CalibrationAdapter) EmbedPassages(ctx context.Context, p calibration.Profile, gen uint64, texts []string) ([][]float32, error) {
	b := a.backends[p.SpaceID]
	return b.embed(ctx, gen, texts, b.Passages, "calibration")
}

type calibrationRequest struct {
	grant  policy.Grant
	space  [32]byte
	policy calibration.Policy
}
type calibrationKey struct{}

func (a *CalibrationAdapter) target(v storage.View, g policy.Grant, p calibration.Profile) calibration.Target {
	t := calibration.Target{Vault: vaultKey(scopeOf(g)), Profile: p, SampleRev: v.Stamp().Seq}
	if m := a.backends[p.SpaceID].Manager; m != nil {
		t.ProviderGen = m.ConfigGeneration()
	}
	return t
}

func (a *CalibrationAdapter) Heads(ctx context.Context, t calibration.Target) iter.Seq2[calibration.Head, error] {
	return func(yield func(calibration.Head, error) bool) {
		req, ok := ctx.Value(calibrationKey{}).(calibrationRequest)
		if !ok {
			yield(calibration.Head{}, policy.ErrInvalidGrant)
			return
		}
		v, err := a.runtime.store.Pin(ctx, req.grant)
		if err != nil {
			yield(calibration.Head{}, err)
			return
		}
		defer v.Close()
		if a.target(v, req.grant, t.Profile) != t {
			yield(calibration.Head{}, storage.ErrConflict)
			return
		}
		ids, err := v.Memories().ListByState(codec.StateActive)
		if err != nil {
			yield(calibration.Head{}, err)
			return
		}
		for _, id := range ids {
			if err := ctx.Err(); err != nil {
				yield(calibration.Head{}, err)
				return
			}
			retired, err := v.Memories().IsRetired(id)
			if err != nil {
				yield(calibration.Head{}, err)
				return
			}
			if retired {
				continue
			}
			vec, ok, err := currentVector(v, req.space, id, false)
			if err != nil {
				yield(calibration.Head{}, err)
				return
			}
			if !ok {
				continue
			}
			h, body, ok, err := v.Memories().Get(id)
			if err != nil {
				yield(calibration.Head{}, err)
				return
			}
			if !ok {
				continue
			}
			if !yield(calibration.Head{ID: hex.EncodeToString(id[:]), Active: true, Text: h.Concept + " " + body, InputRev: h.InputRev, VectorRev: vec.InputRev, Vector: vec.ToFloat32(), SpaceID: t.Profile.SpaceID}, nil) {
				return
			}
		}
	}
}

func (a *CalibrationAdapter) Update(ctx context.Context, t calibration.Target, apply func(calibration.Target, calibration.Policy, calibration.Snapshot) (calibration.Snapshot, bool)) error {
	req, ok := ctx.Value(calibrationKey{}).(calibrationRequest)
	if !ok {
		return policy.ErrInvalidGrant
	}
	release, err := a.runtime.enter(ctx, req.grant, storage.DefaultQueueMaxEnvelopes)
	if err != nil {
		return err
	}
	defer release()
	if err := a.checkAuthority(); err != nil {
		return err
	}
	v, err := a.runtime.store.Pin(ctx, req.grant)
	if err != nil {
		return err
	}
	defer v.Close()
	if err := a.AwaitPermit(ctx, t.Profile, t.ProviderGen); err != nil {
		return err
	}
	key := prefix.CalibrationSnapshotKey(scopeOf(req.grant), req.space)
	var previous calibration.Snapshot
	if err := readJSON(a.metadata, key, &previous); err != nil {
		return err
	}
	next, ok := apply(a.target(v, req.grant, t.Profile), req.policy, previous)
	if !ok {
		return nil
	}
	return a.metadata.write(func(b *pebble.Batch) error { return putJSON(b, key, next) })
}

func (a *CalibrationAdapter) Floor(ctx context.Context, g policy.Grant, s spaces.SpaceSpec, p calibration.Policy) (calibration.Floor, error) {
	t, err := a.runtime.admit()
	if err != nil {
		return calibration.Floor{}, err
	}
	defer a.runtime.tracker.Complete(t)
	profile, err := a.profile(s)
	if err != nil {
		return calibration.Floor{}, err
	}
	spec, _ := StorageSpec(s)
	v, err := a.runtime.store.Pin(ctx, g)
	if err != nil {
		return calibration.Floor{}, err
	}
	defer v.Close()
	var saved calibration.Snapshot
	if err := readJSON(a.metadata, prefix.CalibrationSnapshotKey(scopeOf(g), spec.SpaceID()), &saved); err != nil {
		return calibration.Floor{}, err
	}
	return calibration.Resolve(a.target(v, g, profile), p, saved, calibration.Pending)
}

func (a *CalibrationAdapter) Schedule(ctx context.Context, g policy.Grant, s spaces.SpaceSpec, p calibration.Policy) (work.Ticket, <-chan error, error) {
	r := a.runtime
	root, err := r.admit()
	if err != nil {
		return 0, nil, err
	}
	defer r.tracker.Complete(root)
	if err := g.Allows(policy.OpMutate, r.clock.NowUnixNano()); err != nil {
		return 0, nil, err
	}
	if err := a.checkAuthority(); err != nil {
		return 0, nil, err
	}
	profile, err := a.profile(s)
	if err != nil {
		return 0, nil, err
	}
	if a.coordinator == nil || a.backends[profile.SpaceID].Manager == nil {
		return 0, nil, storage.ErrNotFound
	}
	spec, _ := StorageSpec(s)
	v, err := r.store.Pin(ctx, g)
	if err != nil {
		return 0, nil, err
	}
	target := a.target(v, g, profile)
	v.Close()
	if p.SemanticFloor != nil {
		f := *p.SemanticFloor
		p.SemanticFloor = &f
	}
	if p.ModelCorpusPriorEnabled != nil {
		enabled := *p.ModelCorpusPriorEnabled
		p.ModelCorpusPriorEnabled = &enabled
	}
	child, err := r.tracker.SpawnChild(root)
	if err != nil {
		return 0, nil, err
	}
	request := calibrationRequest{g, spec.SpaceID(), p}
	run, cancel := context.WithCancel(context.WithValue(ctx, calibrationKey{}, request))
	stop := context.AfterFunc(r.background, cancel)
	result := a.coordinator.Schedule(run, target, p)
	done := make(chan error, 1)
	go func() {
		defer close(done)
		defer cancel()
		defer stop()
		defer r.tracker.Complete(child)
		done <- <-result
	}()
	return root, done, nil
}
