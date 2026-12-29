package replication

import (
	"context"
	"errors"
	"fmt"
	"time"
)

func (n *Node) vote(candidate string, q Request) error {
	role := n.members[n.cfg.ID]
	s := n.state
	if !n.members[candidate].candidate() || role == Observer || q.Term == 0 || q.Term < s.Term || q.Op == Freeze && role == Sentinel {
		return ErrFenced
	}
	same := q.Term == s.Term && s.VotedFor == candidate
	if n.clock.Mono() < n.restartUntil || !same && (q.Term == s.Term || n.clock.Mono() < n.grantUntil) {
		return ErrFenced
	}
	if !same {
		n.fence()
		s.Term = q.Term
		s.VotedFor = candidate
		if err := n.save(s); err != nil {
			return err
		}
	}
	if q.Op == Grant {
		n.grantUntil = deadline(n.clock.Mono(), n.cfg.GrantDuration)
	}
	return nil
}

func (n *Node) Promote(ctx context.Context, term uint64) error {
	return n.elect(ctx, term, Handoff{}, false)
}

func (n *Node) PromoteExternallyFenced(ctx context.Context, term uint64) error {
	if n.cfg.VerifyExternalFence == nil {
		return ErrExternalFence
	}
	if err := n.cfg.VerifyExternalFence(ctx, n.cfg.ID, term); err != nil {
		return err
	}
	return n.elect(ctx, term, Handoff{}, true)
}

func (n *Node) quorum(ctx context.Context, term uint64) (time.Duration, error) {
	until := deadline(n.clock.Mono(), n.conservative(n.cfg.GrantDuration))
	votes := 0
	for _, m := range n.cfg.Members {
		if m.Role == Observer {
			continue
		}
		r, err := n.call(ctx, m.ID, Request{Op: Grant, Term: term})
		if err == nil && r.State.Term == term && r.State.VotedFor == n.cfg.ID {
			votes++
		}
		if m.ID == n.cfg.ID && err != nil {
			return 0, err
		}
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if votes <= n.voters/2 || n.clock.Mono() >= until {
		return 0, ErrQuorum
	}
	return until, nil
}

func (n *Node) elect(ctx context.Context, term uint64, h Handoff, external bool) error {
	if !n.campaigning.CompareAndSwap(false, true) {
		return ErrFenced
	}
	defer n.campaigning.Store(false)
	if n.cfg.AutoTakeoverDisabled && !external {
		return ErrExternalFence
	}
	n.enter()
	before := n.state
	blocked := n.failed || n.live() || before.Pending.ID != "" || !before.complete() || !n.members[n.cfg.ID].candidate() || term <= before.Term
	n.leave()
	if blocked {
		return ErrFenced
	}
	bootstrap := before.BarrierID != n.policy
	if bootstrap {
		if n.members[n.cfg.ID] != Cortex {
			return ErrBarrier
		}
		var canonical Digest
		for _, m := range n.cfg.Members {
			r, err := n.call(ctx, m.ID, Request{Op: Barrier})
			if err != nil {
				return fmt.Errorf("%w: %s: %w", ErrBarrier, m.ID, err)
			}
			if m.Role == Sentinel {
				continue
			}
			if r.CanonicalDigest == (Digest{}) || canonical != (Digest{}) && canonical != r.CanonicalDigest {
				return fmt.Errorf("%w: replicated data differs on %s", ErrBarrier, m.ID)
			}
			canonical = r.CanonicalDigest
		}
	}
	until, err := n.quorum(ctx, term)
	if err != nil {
		return err
	}
	positions := make(map[string]State)
	for _, m := range n.cfg.Members {
		if !m.Role.candidate() {
			continue
		}
		r, err := n.call(ctx, m.ID, Request{Op: Freeze, Term: term})
		if err != nil {
			if m.ID == before.LeaderID && (errors.Is(err, ErrUnavailable) || errors.Is(err, ErrAuthentication)) {
				continue
			}
			return fmt.Errorf("%w: %s: %w", ErrPosition, m.ID, err)
		}
		s := r.State
		if s.Term != term || s.VotedFor != n.cfg.ID || s.HistoryID != before.HistoryID || s.LeaderTerm > before.LeaderTerm || s.LeaderTerm == before.LeaderTerm && s.LeaderID != before.LeaderID {
			return ErrPosition
		}
		positions[m.ID] = s
	}
	n.enter()
	defer n.leave()
	if n.failed || n.state != positions[n.cfg.ID] || !n.state.complete() || n.state.Pending.ID != "" {
		return ErrFenced
	}
	if h.ID != "" && (n.state.Head != h.Final || h.From != before.LeaderID || h.Term != term || h.Target != n.cfg.ID) {
		return ErrPosition
	}
	for id, s := range positions {
		if !s.complete() || !n.proven(s.Head) {
			return fmt.Errorf("%w: %s", ErrPosition, id)
		}
		if !bootstrap && h.ID == "" && id != before.LeaderID && s.Head == n.state.Head && id < n.cfg.ID {
			return fmt.Errorf("%w: prefer %s", ErrPosition, id)
		}
	}
	if n.clock.Mono() >= until || ctx.Err() != nil {
		return ErrQuorum
	}
	s := n.state
	s.LeaderID = n.cfg.ID
	s.LeaderTerm = term
	s.BarrierID = n.policy
	s.UnknownLoss = s.UnknownLoss || !bootstrap && h.ID == "" && before.LeaderID != n.cfg.ID
	if h.ID != "" {
		s.Completed = h
	}
	if err := n.save(s); err != nil {
		return err
	}
	if n.clock.Mono() >= until {
		return ErrQuorum
	}
	n.authority = AuthoritySnapshot{n.cfg.ID, term, s.HistoryID, until}
	n.paused = false
	return nil
}

func (n *Node) Renew(ctx context.Context) error {
	a, err := n.Authority()
	if err != nil {
		return err
	}
	until, err := n.quorum(ctx, a.Term)
	if err != nil {
		return err
	}
	n.enter()
	defer n.leave()
	if !n.live() || n.authority != a || n.paused || n.clock.Mono() >= until {
		return ErrFenced
	}
	n.authority.LeaseUntilMono = until
	return nil
}
