// Package mirror writes the plan and Sortie's own activity to a second
// tracker that people read, and never takes work from it. It reaches the
// mirror only through the tracker adapter contract and the write
// capabilities the mirror's kind declares, so it is the same code for
// every tracker kind.
package mirror

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/sortie-ai/sortie/internal/config"
	"github.com/sortie-ai/sortie/internal/domain"
	"github.com/sortie-ai/sortie/internal/persistence"
	"github.com/sortie-ai/sortie/internal/plan"
	"github.com/sortie-ai/sortie/internal/registry"
)

// passDeadline bounds one pass.
const passDeadline = 5 * time.Minute

// maxBackoff is the longest wait after failed passes, unless the poll
// interval is longer.
const maxBackoff = 10 * time.Minute

// Ledger stores the comments a mirror is owed. [*persistence.Store]
// implements it.
type Ledger interface {
	MirrorBaselined(ctx context.Context, mirror string) (bool, error)
	AddMirrorComments(ctx context.Context, mirror string, comments []persistence.NewMirrorComment, baseline bool) (int, error)
	MirrorCommentKeys(ctx context.Context, mirror string) (map[string]string, error)
	UnpostedMirrorComments(ctx context.Context, mirror string) ([]persistence.MirrorComment, error)
	SetMirrorCommentStatus(ctx context.Context, mirror, key, status string) error
	DeleteMirrorComment(ctx context.Context, mirror, key string) error
}

// Source is the tracker the mirror mirrors: a plan graph source that
// finds its stories by plan key.
type Source interface {
	domain.TrackerAdapter
	domain.PlanKeyFinder
	plan.GraphSource
}

// Params configures a [Mirror].
type Params struct {
	// Source is the workflow's tracker.
	Source Source

	// Target is the mirror's adapter and its registered meta. Its States
	// is set by [New]; Repositories and RequiresRepository report the
	// workflow's repositories.
	Target plan.Tracker

	// Config returns the current tracker and mirror sections. The mirror
	// section's kind, endpoint and project are read once, by New.
	Config func() (tracker config.TrackerConfig, mirror config.TrackerConfig)

	// Interval returns the poll interval.
	Interval func() time.Duration

	Ledger Ledger
	Logger *slog.Logger

	// Now returns the current time. Nil is [time.Now].
	Now func() time.Time
}

// Mirror keeps one mirror tracker. Safe for concurrent use.
type Mirror struct {
	p      Params
	id     string
	syncer *plan.Syncer

	mu     sync.Mutex
	status Status
}

// Identity is a mirror's key in the ledger: the hex SHA-256 of its kind,
// endpoint and project.
func Identity(kind, endpoint, project string) string {
	sum := sha256.Sum256([]byte(kind + "\x00" + endpoint + "\x00" + project))
	return hex.EncodeToString(sum[:])
}

// New returns the mirror p describes. It refuses an adapter that cannot
// find issues by plan key.
func New(p Params) (*Mirror, error) {
	if _, ok := p.Target.Adapter.(domain.PlanKeyFinder); !ok {
		return nil, errors.New("mirror: the mirror's adapter cannot find issues by plan key")
	}
	if p.Now == nil {
		p.Now = time.Now
	}
	if p.Logger == nil {
		p.Logger = slog.Default()
	}
	_, mc := p.Config()
	t := p.Target
	t.States = func() domain.TrackerStates {
		_, mc := p.Config()
		return mc.States()
	}
	m := &Mirror{p: p, id: Identity(mc.Kind, mc.Endpoint, mc.Project), syncer: plan.NewSyncer(t)}
	m.status = Status{Kind: mc.Kind, Project: mc.Project, MissingCapabilities: missingCapabilities(t)}
	return m, nil
}

func missingCapabilities(t plan.Tracker) []registry.WriteCapability {
	out := []registry.WriteCapability{}
	for _, c := range registry.AllWriteCapabilities() {
		if !t.Has(c) {
			out = append(out, c)
		}
	}
	return out
}

// Status returns what the last pass found.
func (m *Mirror) Status() Status {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.status.clone()
}

func (m *Mirror) update(fn func(*Status)) {
	m.mu.Lock()
	defer m.mu.Unlock()
	fn(&m.status)
}

// Run makes a pass at once and then every poll interval, waiting twice as
// long after each failed pass, up to ten minutes or the poll interval when
// that is longer, until ctx ends.
func (m *Mirror) Run(ctx context.Context) {
	failures := 0
	var wait time.Duration
	for {
		next := m.p.Now().Add(wait)
		m.update(func(s *Status) { s.NextPassAt = next.UTC().Format(time.RFC3339) })
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		pctx, cancel := context.WithTimeout(ctx, passDeadline)
		err := m.Pass(pctx)
		cancel()
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			failures++
			m.p.Logger.Warn("mirror pass failed", slog.Any("error", err), slog.Int("failed_passes", failures))
		} else {
			failures = 0
		}
		wait = nextWait(m.p.Interval(), failures)
	}
}

// nextWait is the wait before the next pass after failures failed passes
// in a row.
func nextWait(interval time.Duration, failures int) time.Duration {
	if failures == 0 {
		return interval
	}
	ceiling := max(maxBackoff, interval)
	wait := interval
	for range failures {
		wait *= 2
		if wait >= ceiling {
			return ceiling
		}
	}
	return wait
}

// Pass makes the mirror match the plan graph and the tracker's states, then
// posts the comments the mirror is owed. A write the mirror refuses is
// recorded and passed over; an error that ends the pass is returned.
func (m *Mirror) Pass(ctx context.Context) error {
	started := m.p.Now().UTC().Format(time.RFC3339)
	err := m.pass(ctx)
	m.update(func(s *Status) {
		s.LastPassAt = started
		if err != nil {
			s.LastError = err.Error()
			return
		}
		s.LastError = ""
		s.LastSuccessAt = started
	})
	return err
}

func (m *Mirror) pass(ctx context.Context) error {
	g, err := m.p.Source.PlanGraph(ctx)
	if err != nil {
		return fmt.Errorf("read the plan graph: %w", err)
	}
	if g.SchemaVersion < 3 {
		return fmt.Errorf("the plan graph is version %d; a mirror needs version 3, which carries each story's state", g.SchemaVersion)
	}
	trackerIssues, err := m.p.Source.ListPlanIssues(ctx, false)
	if err != nil {
		return fmt.Errorf("read the tracker's stories: %w", err)
	}
	states := map[string]string{}
	trackerIDs := map[string]string{}
	for _, i := range trackerIssues {
		states[i.PlanKey] = i.State
		trackerIDs[i.PlanKey] = i.ID
	}
	tc, mc := m.p.Config()
	want, unmapped := targets(g, states, tc, mc)

	p, err := plan.ComputeMirror(ctx, g, m.syncer.Tracker(), want, mc.CancelState)
	if err != nil {
		return fmt.Errorf("read the mirror: %w", err)
	}
	res, applyErr := m.syncer.ApplyMirror(ctx, p)

	moved := map[string]bool{}
	for _, k := range res.Moved {
		moved[k] = true
	}
	removed := []plan.IssueRef{}
	for _, o := range p.Orphans {
		inCancel := true
		for _, mv := range p.Moves {
			if mv.PlanKey == o.PlanKey {
				inCancel = moved[o.PlanKey]
			}
		}
		if !inCancel || mc.CancelState == "" {
			removed = append(removed, o)
		}
	}
	m.update(func(s *Status) {
		s.Owed.PlanWrites, s.Owed.Moves = res.OwedWrites, res.OwedMoves
		s.UnmappedStates = append([]Unmapped{}, unmapped...)
		s.RemovedFromPlan = removed
		s.UnlistedRepositories = append([]plan.UnlistedRepository{}, p.UnlistedRepositories...)
		s.MissingRepositories = append([]string{}, p.MissingRepositories...)
		s.Failures = append([]plan.Failure{}, res.Failures...)
	})
	if applyErr != nil {
		m.countOwedComments(ctx)
		return fmt.Errorf("write to the mirror: %w", applyErr)
	}

	commentErr := m.comments(ctx, g, trackerIDs, p.Orphans, res.Issues)
	m.countOwedComments(ctx)
	return commentErr
}

func (m *Mirror) countOwedComments(ctx context.Context) {
	rows, err := m.p.Ledger.UnpostedMirrorComments(ctx, m.id)
	if err != nil {
		return
	}
	m.update(func(s *Status) { s.Owed.Comments = len(rows) })
}

// comments finds the comments the mirror is owed, records them, and posts
// each story's in order.
func (m *Mirror) comments(ctx context.Context, g plan.Graph, trackerIDs map[string]string, orphans []plan.IssueRef, issues map[string]string) error {
	var decisions, posted []persistence.NewMirrorComment
	inGraph := map[string]bool{}
	for _, n := range g.Nodes {
		inGraph[n.PlanKey] = true
		for _, d := range n.Decisions {
			if d.Decision != "withdraw" && d.Decision != "cancel" {
				continue
			}
			decisions = append(decisions, persistence.NewMirrorComment{
				Key: "decision:" + d.Commit + ":" + d.Path, PlanKey: n.PlanKey, Body: decisionText(d)})
		}
	}
	for _, n := range g.Nodes {
		id, ok := trackerIDs[n.PlanKey]
		if !ok || n.Kind != plan.KindStory {
			continue
		}
		cs, err := m.p.Source.FetchIssueComments(ctx, id)
		if err != nil {
			return fmt.Errorf("read the tracker's comments on %s: %w", n.PlanKey, err)
		}
		for _, c := range cs {
			posted = append(posted, persistence.NewMirrorComment{Key: "tracker:" + id + ":" + c.ID, PlanKey: n.PlanKey, Body: c.Body})
		}
	}

	keys, err := m.p.Ledger.MirrorCommentKeys(ctx, m.id)
	if err != nil {
		return err
	}
	for key := range keys {
		if planKey, ok := strings.CutPrefix(key, "removed:"); ok && inGraph[planKey] {
			if err := m.p.Ledger.DeleteMirrorComment(ctx, m.id, key); err != nil {
				return err
			}
		}
	}
	baselined, err := m.p.Ledger.MirrorBaselined(ctx, m.id)
	if err != nil {
		return err
	}
	// A decision moves a story; Sortie's comments about the move come
	// after it. The first pass records what exists as posted.
	if _, err := m.p.Ledger.AddMirrorComments(ctx, m.id, slices.Concat(decisions, posted), !baselined); err != nil {
		return err
	}
	var removals []persistence.NewMirrorComment
	for _, o := range orphans {
		removals = append(removals, persistence.NewMirrorComment{Key: "removed:" + o.PlanKey, PlanKey: o.PlanKey,
			Body: "This story left the plan: its plan key " + o.PlanKey + " is no longer in the spec store's plan graph."})
	}
	if len(removals) > 0 {
		if _, err := m.p.Ledger.AddMirrorComments(ctx, m.id, removals, false); err != nil {
			return err
		}
	}
	return m.post(ctx, issues)
}

func decisionText(d plan.Decision) string {
	verb := "withdrew the approval of this story"
	if d.Decision == "cancel" {
		verb = "cancelled this story"
	}
	text := d.By + " " + verb + " in the spec store (commit " + shortCommit(d.Commit) + ")."
	if d.Reason != "" {
		text += "\n\nReason: " + d.Reason
	}
	return text
}

func shortCommit(c string) string {
	if len(c) > 12 {
		return c[:12]
	}
	return c
}

// post posts the owed comments of each story that has a mirror issue, in
// sequence order. A comment found posting is first looked for on the
// mirror issue. A failed post stops that story's comments; an error that
// ends the pass stops all of them.
func (m *Mirror) post(ctx context.Context, issues map[string]string) error {
	rows, err := m.p.Ledger.UnpostedMirrorComments(ctx, m.id)
	if err != nil {
		return err
	}
	stopped := map[string]bool{}
	existing := map[string][]domain.Comment{}
	var failures []plan.Failure
	for _, c := range rows {
		if stopped[c.PlanKey] {
			continue
		}
		issueID := issues[c.PlanKey]
		if issueID == "" {
			stopped[c.PlanKey] = true
			continue
		}
		if c.Status == persistence.MirrorCommentPosting {
			cs, ok := existing[c.PlanKey]
			if !ok {
				cs, err = m.p.Target.Adapter.FetchIssueComments(ctx, issueID)
				if err != nil {
					if plan.EndsMirrorPass(err) {
						return err
					}
					stopped[c.PlanKey] = true
					failures = append(failures, plan.Failure{Op: "read_comments", PlanKey: c.PlanKey, Error: err.Error()})
					continue
				}
				existing[c.PlanKey] = cs
			}
			if slices.ContainsFunc(cs, func(x domain.Comment) bool { return x.Body == c.Body }) {
				if err := m.p.Ledger.SetMirrorCommentStatus(ctx, m.id, c.Key, persistence.MirrorCommentPosted); err != nil {
					return err
				}
				continue
			}
		}
		if err := m.p.Ledger.SetMirrorCommentStatus(ctx, m.id, c.Key, persistence.MirrorCommentPosting); err != nil {
			return err
		}
		if err := m.p.Target.Adapter.CommentIssue(ctx, issueID, c.Body); err != nil {
			if plan.EndsMirrorPass(err) {
				m.addFailures(failures)
				return err
			}
			stopped[c.PlanKey] = true
			failures = append(failures, plan.Failure{Op: "comment", PlanKey: c.PlanKey, Error: err.Error()})
			continue
		}
		if err := m.p.Ledger.SetMirrorCommentStatus(ctx, m.id, c.Key, persistence.MirrorCommentPosted); err != nil {
			return err
		}
	}
	m.addFailures(failures)
	return nil
}

func (m *Mirror) addFailures(fs []plan.Failure) {
	if len(fs) == 0 {
		return
	}
	m.update(func(s *Status) { s.Failures = append(s.Failures, fs...) })
}
