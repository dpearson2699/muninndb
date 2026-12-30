package engine

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/scrypster/muninndb/internal/storage"
	"github.com/scrypster/muninndb/internal/transport/mbp"
)

func (e *Engine) Consolidate(ctx context.Context, vault string, ids []string, mergedContent string) (*ConsolidateResult, error) {
	if err := e.refuseWrite(ctx); err != nil {
		return nil, err
	}
	if len(ids) < 2 || len(ids) > 50 || strings.TrimSpace(mergedContent) == "" {
		return nil, fmt.Errorf("%w: consolidate requires 2 to 50 distinct ids and nonblank merged content", ErrInvalidRequest)
	}
	targets := make([]storage.ULID, len(ids))
	names := make(map[storage.ULID]string, len(ids))
	for i, name := range ids {
		id, err := storage.ParseULID(name)
		if err != nil || id == (storage.ULID{}) || names[id] != "" {
			return nil, fmt.Errorf("%w: invalid or repeated consolidation id at index %d", ErrInvalidRequest, i)
		}
		targets[i], names[id] = id, name
	}

	ctx = e.withWriterIdentity(ctx)
	ws, release, err := e.beginSpaceWrite(vault)
	if err != nil {
		return nil, err
	}
	defer release()
	e.activity.Record(ws)

	unlock := e.lockSupersedeTargets(ws, targets)
	at := time.Now()
	result, created, err := e.consolidateAt(ctx, vault, ws, targets, names, mergedContent, at)
	unlock()
	if err != nil {
		return nil, err
	}
	if created != nil {
		e.noteTwinWrite(ctx, ws, created.vault, result.MergedID, 0)
		e.finishWrite(context.WithoutCancel(ctx), created)
		e.writeResponse(ws, created.vault, created.eng, at, "")
	}
	return result, nil
}

func (e *Engine) consolidateAt(ctx context.Context, vault string, ws [8]byte, targets []storage.ULID, names map[storage.ULID]string, content string, at time.Time) (*ConsolidateResult, *preparedWrite, error) {
	ctx, snapshot, err := e.store.ReadSnapshot(storage.ContextWithNoAccessCacheStamp(ctx), ws)
	if err != nil {
		return nil, nil, err
	}
	defer snapshot.Close()
	var result ConsolidateResult
	var refused []error
	var eligible []storage.ULID
	var survivor *storage.Engram
	var sources []*storage.Engram
	for _, id := range targets {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		source, err := e.store.GetEngram(ctx, ws, id)
		if err != nil && !errors.Is(err, storage.ErrNotFound) {
			return nil, nil, err
		}
		current, err := e.store.IsCurrentHead(ctx, ws, id)
		if err != nil {
			return nil, nil, err
		}
		if err := consolidationSourceError(source, current, at); err != nil {
			if !slices.ContainsFunc(refused, func(prev error) bool { return prev.Error() == err.Error() }) {
				refused = append(refused, err)
			}
			result.Warnings = append(result.Warnings, fmt.Sprintf("failed to supersede %s: %v", names[id], err))
			continue
		}
		eligible = append(eligible, id)
		if survivor == nil && source.Content == content {
			survivor = source
			continue
		}
		sources = append(sources, source)
		result.Archived = append(result.Archived, names[id])
	}
	if len(sources) == 0 {
		return nil, nil, fmt.Errorf("no sources to replace: %w", errors.Join(refused...))
	}
	var created *preparedWrite
	if survivor == nil {
		req := consolidationRequest(vault, content, sources)
		p, err := e.prepareWrite(ctx, ws, req, at)
		if err != nil {
			return nil, nil, err
		}
		created, survivor = &p, p.eng
	}
	if err := e.store.CommitConsolidation(ctx, ws, eligible, survivor, at); err != nil {
		return nil, nil, engramWriteError(err)
	}
	result.MergedID = survivor.ID
	return &result, created, nil
}

func consolidationSourceError(source *storage.Engram, current bool, at time.Time) error {
	switch {
	case source == nil:
		return ErrInvalidID
	case !current:
		return ErrEvolveTargetSuperseded
	case source.IsExpired(at):
		return fmt.Errorf("%w: source is not current", ErrInvalidRequest)
	}
	if err := linkEndpointStateErr(source.State); err != nil {
		return err
	}
	return validateStampTime(at, source.EffectiveValidFrom())
}

func consolidationRequest(vault, content string, sources []*storage.Engram) *mbp.WriteRequest {
	trust := storage.TrustVerified
	kind, label := sources[0].MemoryType, sources[0].TypeLabel
	var importance float32
	for _, source := range sources {
		level := source.Trust
		if level == storage.TrustUnset {
			level = storage.TrustInferred
		}
		trust = max(trust, level)
		if kind != source.MemoryType {
			kind, label = storage.TypeFact, ""
		} else if label != source.TypeLabel {
			label = ""
		}
		importance = max(importance, source.Importance)
	}
	req := &mbp.WriteRequest{
		Vault: vault, Concept: "Consolidated memory", Content: content,
		Trust: trust.String(), MemoryType: uint8(kind), TypeLabel: label,
	}
	if importance != 0 {
		req.Importance = &importance
	}
	return req
}
