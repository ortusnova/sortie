package mirrortest

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"log/slog"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/sortie-ai/sortie/internal/config"
	"github.com/sortie-ai/sortie/internal/domain"
	"github.com/sortie-ai/sortie/internal/mirror"
	"github.com/sortie-ai/sortie/internal/persistence"
	"github.com/sortie-ai/sortie/internal/plan"
	"github.com/sortie-ai/sortie/internal/registry"
)

// Harness gives the suite a mirror to test.
type Harness struct {
	// New returns a mirror adapter on a project the suite may write to,
	// the meta its kind registered, and the mirror section: its kind,
	// endpoint and project, and a state for every role. It is called once
	// for each subtest.
	New func(t *testing.T) (domain.TrackerAdapter, registry.TrackerMeta, config.TrackerConfig)
}

// rig is one subtest's source, mirror adapter and ledger.
type rig struct {
	t      *testing.T
	ctx    context.Context
	source *Source
	target *down
	meta   registry.TrackerMeta
	cfg    config.TrackerConfig
	ledger *persistence.Store
	mirror *mirror.Mirror
	change string
}

func newRig(t *testing.T, h Harness) *rig {
	t.Helper()
	adapter, meta, cfg := h.New(t)
	ledger, err := persistence.Open(context.Background(), filepath.Join(t.TempDir(), "sortie.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ledger.Close() }) //nolint:errcheck // test cleanup
	if err := ledger.Migrate(context.Background()); err != nil {
		t.Fatal(err)
	}
	var b [4]byte
	_, _ = rand.Read(b[:])
	r := &rig{t: t, ctx: context.Background(), source: NewSource(), target: &down{TrackerAdapter: adapter},
		meta: meta, cfg: cfg, ledger: ledger, change: "mt-" + hex.EncodeToString(b[:])}
	r.restart()
	return r
}

// restart builds a new mirror over the same adapter and ledger, as a
// restart of Sortie does.
func (r *rig) restart() {
	r.t.Helper()
	m, err := mirror.New(mirror.Params{
		Source:   r.source,
		Target:   plan.Tracker{Adapter: r.target, Meta: r.meta},
		Config:   func() (config.TrackerConfig, config.TrackerConfig) { return SourceStates, r.cfg },
		Interval: func() time.Duration { return time.Minute },
		Ledger:   r.ledger,
		Logger:   slog.New(slog.DiscardHandler),
	})
	if err != nil {
		r.t.Fatal(err)
	}
	r.mirror = m
}

func (r *rig) pass() {
	r.t.Helper()
	if err := r.mirror.Pass(r.ctx); err != nil {
		r.t.Fatalf("mirror pass: %v", err)
	}
}

func (r *rig) issue(key string) domain.PlanIssue {
	r.t.Helper()
	i, err := r.target.TrackerAdapter.(domain.PlanKeyFinder).FindIssueByPlanKey(r.ctx, key)
	if err != nil {
		r.t.Fatalf("find %s in the mirror: %v", key, err)
	}
	return i
}

func (r *rig) issuesWithKey(key string) int {
	r.t.Helper()
	all, err := r.target.TrackerAdapter.(domain.PlanKeyFinder).ListPlanIssues(r.ctx, false)
	if err != nil {
		r.t.Fatal(err)
	}
	n := 0
	for _, i := range all {
		if i.PlanKey == key {
			n++
		}
	}
	return n
}

func (r *rig) comments(key string) []string {
	r.t.Helper()
	cs, err := r.target.TrackerAdapter.FetchIssueComments(r.ctx, r.issue(key).ID)
	if err != nil {
		r.t.Fatal(err)
	}
	out := []string{}
	for _, c := range cs {
		out = append(out, c.Body)
	}
	return out
}

func (r *rig) wantState(key, want string) {
	r.t.Helper()
	if got := r.issue(key).State; !strings.EqualFold(got, want) {
		r.t.Errorf("mirror state of %s = %q, want %q", key, got, want)
	}
}

// Run runs the mirror conformance suite against the harness's adapter.
func Run(t *testing.T, h Harness) {
	t.Run("every node is mirrored in its state", func(t *testing.T) {
		r := newRig(t, h)
		keys := r.source.AddEpic(r.change, "a", "b")
		r.source.Block(keys[0], keys[1])
		r.source.SetState(keys[0], SourceStates.ReleaseState)
		r.pass()

		epic, a, b := r.issue(r.change), r.issue(keys[0]), r.issue(keys[1])
		r.wantState(keys[0], r.cfg.ReleaseState)
		r.wantState(keys[1], r.cfg.BacklogState)
		r.wantState(r.change, r.cfg.BacklogState)
		if r.meta.HasWriteCapability(registry.CapSetParent) && (a.ParentID != epic.ID || b.ParentID != epic.ID) {
			t.Errorf("stories' parents = %q, %q; want the epic %q", a.ParentID, b.ParentID, epic.ID)
		}
		if r.meta.HasWriteCapability(registry.CapLinkDependency) && !slices.Contains(b.BlockedBy, a.ID) {
			t.Errorf("%s blocked by %v, want %s", keys[1], b.BlockedBy, a.ID)
		}
		if a.Labels != nil && !slices.ContainsFunc(a.Labels, func(l string) bool { return strings.EqualFold(l, plan.ReviewLabelPrefix+plan.ReviewHuman) }) {
			t.Errorf("labels of %s = %v, want its review label", keys[0], a.Labels)
		}
		if st := r.mirror.Status(); st.Owed != (mirror.Owed{}) || len(st.Failures) != 0 || st.LastError != "" {
			t.Errorf("status = %+v, want nothing owed", st)
		}
	})

	t.Run("a story runs", func(t *testing.T) {
		r := newRig(t, h)
		keys := r.source.AddEpic(r.change, "a")
		r.source.SetState(keys[0], SourceStates.ReleaseState)
		r.pass()
		r.source.SetState(keys[0], SourceStates.InProgressState)
		r.pass()
		r.wantState(keys[0], r.cfg.InProgressState)
		r.wantState(r.change, r.cfg.InProgressState)
		r.source.SetState(keys[0], SourceStates.DoneState)
		r.pass()
		r.wantState(keys[0], r.cfg.DoneState)
		r.wantState(r.change, r.cfg.DoneState)
	})

	t.Run("a withdrawal", func(t *testing.T) {
		r := newRig(t, h)
		keys := r.source.AddEpic(r.change, "a")
		r.source.SetState(keys[0], SourceStates.ReleaseState)
		r.pass()
		r.source.SetState(keys[0], SourceStates.BacklogState)
		r.source.Decide(keys[0], "withdraw", "Ada", "the API changed")
		r.pass()
		r.wantState(keys[0], r.cfg.BacklogState)
		cs := r.comments(keys[0])
		if len(cs) != 1 || !strings.Contains(cs[0], "the API changed") || !strings.Contains(cs[0], "Ada") {
			t.Errorf("comments = %q, want the withdrawal and its reason", cs)
		}
	})

	t.Run("Sortie's comments, once and in order", func(t *testing.T) {
		r := newRig(t, h)
		keys := r.source.AddEpic(r.change, "a")
		r.pass()
		for _, text := range []string{"Parked: the tests need a database.", "Resumed after the answer."} {
			if err := r.source.CommentIssue(r.ctx, keys[0], text); err != nil {
				t.Fatal(err)
			}
		}
		r.pass()
		r.pass()
		r.restart()
		r.pass()
		if cs := r.comments(keys[0]); !slices.Equal(cs, []string{"Parked: the tests need a database.", "Resumed after the answer."}) {
			t.Errorf("comments = %q, want both once, in order", cs)
		}
	})

	t.Run("a mirror takes over the issues it holds", func(t *testing.T) {
		r := newRig(t, h)
		keys := r.source.AddEpic(r.change, "a")
		if err := r.source.CommentIssue(r.ctx, keys[0], "Posted before the switch."); err != nil {
			t.Fatal(err)
		}
		r.pass()
		before := r.comments(keys[0])

		// A second Sortie database: the mirror is configured anew over the
		// issues the first one wrote.
		fresh := newRig(t, h)
		fresh.source, fresh.change = r.source, r.change
		fresh.target = r.target
		fresh.restart()
		fresh.pass()
		if n := r.issuesWithKey(keys[0]); n != 1 {
			t.Errorf("issues with plan key %s = %d, want 1", keys[0], n)
		}
		if got := r.comments(keys[0]); !slices.Equal(got, before) {
			t.Errorf("comments after the takeover = %q, want %q", got, before)
		}
	})

	t.Run("a story removed from the plan", func(t *testing.T) {
		r := newRig(t, h)
		keys := r.source.AddEpic(r.change, "a", "b")
		r.source.SetState(keys[1], SourceStates.ReleaseState)
		r.pass()
		r.source.Remove(keys[1])
		r.pass()
		r.pass()
		r.wantState(keys[1], r.cfg.CancelState)
		cs := r.comments(keys[1])
		if len(cs) != 1 || !strings.Contains(cs[0], "left the plan") {
			t.Errorf("comments = %q, want one that the story left the plan", cs)
		}
		for _, o := range r.mirror.Status().RemovedFromPlan {
			if o.PlanKey == keys[1] {
				t.Errorf("%s is still reported as removed after its move", keys[1])
			}
		}
	})

	t.Run("no dependency links", func(t *testing.T) {
		r := newRig(t, h)
		r.meta.WriteCapabilities = slices.DeleteFunc(slices.Clone(r.meta.WriteCapabilities), func(c registry.WriteCapability) bool {
			return c == registry.CapLinkDependency
		})
		r.restart()
		keys := r.source.AddEpic(r.change, "a", "b")
		r.source.Block(keys[0], keys[1])
		r.source.SetState(keys[0], SourceStates.ReleaseState)
		if err := r.source.CommentIssue(r.ctx, keys[0], "Started."); err != nil {
			t.Fatal(err)
		}
		r.pass() // the baseline pass
		if err := r.source.CommentIssue(r.ctx, keys[0], "Half done."); err != nil {
			t.Fatal(err)
		}
		r.pass()
		if len(r.issue(keys[1]).BlockedBy) != 0 {
			t.Error("a blocks relation was written without link_dependency")
		}
		r.wantState(keys[0], r.cfg.ReleaseState)
		if cs := r.comments(keys[0]); !slices.Equal(cs, []string{"Half done."}) {
			t.Errorf("comments = %q, want the one posted after the baseline", cs)
		}
		if !slices.Contains(r.mirror.Status().MissingCapabilities, registry.CapLinkDependency) {
			t.Errorf("missing capabilities = %v, want link_dependency", r.mirror.Status().MissingCapabilities)
		}
	})

	t.Run("the mirror is down", func(t *testing.T) {
		r := newRig(t, h)
		keys := r.source.AddEpic(r.change, "a")
		r.pass()
		r.target.isDown.Store(true)
		r.source.SetState(keys[0], SourceStates.InProgressState)
		if err := r.source.CommentIssue(r.ctx, keys[0], "Working on it."); err != nil {
			t.Fatal(err)
		}
		if err := r.mirror.Pass(r.ctx); err == nil {
			t.Fatal("a pass against a mirror that is down succeeded")
		}
		if st := r.mirror.Status(); st.LastError == "" {
			t.Errorf("status = %+v, want the last error", st)
		}
		if r.source.State(keys[0]) != SourceStates.InProgressState {
			t.Error("the tracker's state changed while the mirror was down")
		}
		r.restart()
		r.target.isDown.Store(false)
		r.pass()
		r.wantState(keys[0], r.cfg.InProgressState)
		if cs := r.comments(keys[0]); !slices.Equal(cs, []string{"Working on it."}) {
			t.Errorf("comments = %q, want the one owed", cs)
		}
		if st := r.mirror.Status(); st.Owed.Comments != 0 || st.LastError != "" {
			t.Errorf("status after recovery = %+v", st)
		}
	})

	t.Run("an issue moved by hand", func(t *testing.T) {
		r := newRig(t, h)
		keys := r.source.AddEpic(r.change, "a")
		r.pass()
		if err := r.target.TransitionIssue(r.ctx, r.issue(keys[0]).ID, r.cfg.ReleaseState); err != nil {
			t.Fatal(err)
		}
		r.pass()
		if r.source.State(keys[0]) != SourceStates.BacklogState {
			t.Errorf("tracker state = %q, want the draft left in the backlog", r.source.State(keys[0]))
		}
	})
}
