package replication

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"
)

type Handoff struct {
	ID, From, Target string
	Term             uint64
	Final            Position
}

var ErrHandoffOutcomeUnknown = errors.New("handoff outcome unknown")

func (n *Node) Handoff(ctx context.Context, id, target string) (Handoff, error) {
	n.enter()
	if id == "" || target == n.cfg.ID || !n.members[target].candidate() || n.paused || !n.live() || n.state.Term == math.MaxUint64 || n.cfg.AutoTakeoverDisabled {
		n.leave()
		return Handoff{}, ErrFenced
	}
	h := Handoff{ID: id, From: n.cfg.ID, Target: target, Term: n.state.Term + 1}
	n.paused = true
	var drain chan struct{}
	if n.accepted > 0 {
		drain = n.drained
	}
	n.leave()
	unknown := func(cause error) (Handoff, error) {
		n.enter()
		defer n.leave()
		if n.state.Term < h.Term {
			n.fence()
			s := n.state
			s.Pending = h
			cause = errors.Join(cause, n.save(s))
		}
		return h, fmt.Errorf("%w: %s term %d: %w", ErrHandoffOutcomeUnknown, id, h.Term, cause)
	}
	if drain != nil {
		select {
		case <-ctx.Done():
			return unknown(ctx.Err())
		case <-drain:
		}
	}
	n.enter()
	h.Final = n.state.Head
	n.leave()
	r, err := n.call(ctx, target, Request{Op: Confirm, Handoff: h})
	if err != nil {
		return unknown(err)
	}
	if r.State.Applied != h.Final || r.State.LeaderTerm != h.Term-1 || !r.State.complete() {
		return unknown(ErrPosition)
	}
	n.enter()
	if !n.live() || n.state.Term != h.Term-1 || n.state.Head != h.Final {
		n.leave()
		return unknown(ErrFenced)
	}
	s := n.state
	s.Pending = h
	err = n.save(s)
	n.fence()
	n.leave()
	if err != nil {
		return unknown(err)
	}
	r, err = n.call(ctx, target, Request{Op: Transfer, Handoff: h})
	if err != nil {
		return unknown(err)
	}
	if r.State.Completed != h {
		return unknown(ErrPosition)
	}
	return h, n.recordOutcome(h)
}

func (n *Node) confirm(ctx context.Context, peer string, key Digest, q Request) (Reply, error) {
	h := q.Handoff
	if peer != h.From || n.cfg.ID != h.Target || h.ID == "" || !n.members[n.cfg.ID].candidate() {
		return Reply{}, ErrFenced
	}
	if err := n.CatchUp(ctx, peer); err != nil {
		return Reply{}, err
	}
	n.enter()
	defer n.leave()
	if !n.authenticated(peer, key) || !n.following.live(n) || !n.state.complete() || n.state.Applied != h.Final || n.state.Term != h.Term-1 {
		return Reply{}, ErrPosition
	}
	return Reply{State: n.state}, nil
}

func (n *Node) receiveHandoff(ctx context.Context, peer string, key Digest, h Handoff) (Reply, error) {
	n.enter()
	valid := h.ID != "" && h.From == peer && h.Target == n.cfg.ID && h.Term-1 == n.state.LeaderTerm && peer == n.state.LeaderID && n.state.Head == h.Final
	n.leave()
	if !valid {
		return Reply{}, ErrPosition
	}
	drift := time.Duration(n.cfg.MaxClockDriftPPM)
	wait := (n.cfg.GrantDuration*(1000000+drift) + 999999 - drift) / (1000000 - drift)
	if err := n.clock.Wait(ctx, wait); err != nil {
		return Reply{}, err
	}
	if !n.authenticated(peer, key) {
		return Reply{}, ErrAuthentication
	}
	if err := n.elect(ctx, h.Term, h, false); err != nil {
		return Reply{}, err
	}
	s, _ := n.Status()
	return Reply{State: s}, nil
}

func (n *Node) ResolveHandoff(ctx context.Context, id string, term uint64) error {
	n.enter()
	h := n.state.Pending
	completed := n.state.Completed
	n.leave()
	if id == "" || term == 0 {
		return ErrPosition
	}
	if completed.ID == id && completed.Term == term {
		return nil
	}
	if h.ID != id || h.Term != term {
		return ErrHandoffOutcomeUnknown
	}
	r, err := n.call(ctx, h.Target, Request{Op: Resolve})
	if err != nil || r.State.Completed != h {
		return errors.Join(ErrHandoffOutcomeUnknown, err)
	}
	return n.recordOutcome(h)
}

func (n *Node) recordOutcome(h Handoff) error {
	n.enter()
	defer n.leave()
	if n.state.Pending != h {
		return ErrHandoffOutcomeUnknown
	}
	s := n.state
	s.Completed = h
	s.Pending = Handoff{}
	return n.save(s)
}
