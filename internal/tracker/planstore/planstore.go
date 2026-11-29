// Package planstore implements [domain.TrackerAdapter] over a spec store's
// plan graph, so that Sortie runs with no tracker at all. Registered under
// kind "plan-store" via an init function.
//
// The plan validator decides which stories may run: it derives each
// story's state from the store's signed decision records and prints the
// plan graph (version 3). The adapter runs the configured command that
// prints it at each candidate fetch, and never derives a state itself. A
// story is offered in the release state only while the graph reads it
// approved; a story that needs revision or is a draft reads in the backlog
// state, a retired or cancelled one in the cancel state, a delivered one in
// the done state. What Sortie writes while it runs an approved story (its
// workflow states, comments and labels) is live state, kept in a file of
// the adapter's own. Pull-back and cancel are people's decisions: the
// adapter refuses a transition to the backlog or the cancel state.
package planstore

import (
	"bytes"
	"context"
	"fmt"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/sortie-ai/sortie/internal/agent/procutil"
	"github.com/sortie-ai/sortie/internal/config"
	"github.com/sortie-ai/sortie/internal/domain"
	"github.com/sortie-ai/sortie/internal/issuekit"
	"github.com/sortie-ai/sortie/internal/plan"
	"github.com/sortie-ai/sortie/internal/registry"
	"github.com/sortie-ai/sortie/internal/trackermetrics"
	"github.com/sortie-ai/sortie/internal/typeutil"
)

// Kind is the tracker kind this package registers.
const Kind = "plan-store"

// defaultCommandTimeout bounds one run of the graph command.
const defaultCommandTimeout = 2 * time.Minute

// commentAuthor names the author of every comment Sortie writes here.
const commentAuthor = "sortie"

func init() {
	registry.Trackers.RegisterWithMeta(Kind, New, registry.TrackerMeta{
		BlockerSource:         registry.BlockersFromCandidates,
		ValidateTrackerConfig: validateConfig,
		PlanGraphSource:       true,
	})
}

// validateConfig checks the state names plan-store reads from the
// workflow; the graph command and the state file are checked when the
// adapter is made.
func validateConfig(fields registry.TrackerConfigFields) []registry.ValidationDiag {
	var diags []registry.ValidationDiag
	diags = append(diags, registry.DiagStateLabelElements("tracker.active_states", fields.ActiveStates, registry.SeverityError)...)
	diags = append(diags, registry.DiagStateLabelElements("tracker.terminal_states", fields.TerminalStates, registry.SeverityError)...)
	diags = append(diags, registry.DiagStateOverlap(fields)...)
	return diags
}

var (
	_ domain.TrackerAdapter = (*Adapter)(nil)
	_ domain.PlanKeyFinder  = (*Adapter)(nil)
	_ plan.GraphSource      = (*Adapter)(nil)
)

// Adapter reads stories from the plan graph its command prints, and keeps
// Sortie's live state about them in a file. Safe for concurrent use.
type Adapter struct {
	*issuekit.StateSource
	command []string
	timeout time.Duration
	live    *liveFile
	run     func(ctx context.Context, argv []string) ([]byte, error)

	mu       sync.RWMutex
	graph    plan.Graph           // the last graph read
	nodes    map[string]plan.Node // story plan key -> node, from the last graph read
	blockers map[string][]string  // story plan key -> the plan keys that block it
	byIdent  map[string]string    // identifier -> plan key
	metrics  domain.Metrics
}

// New creates an [Adapter] from adapter configuration. Required keys:
//   - "graph_command" (list of strings): the command that prints the plan
//     graph as JSON, for example the kit's script that fetches the store
//     and runs the plan validator.
//   - "state_file" (string): the file that keeps Sortie's live state.
//
// Optional: "command_timeout_ms" (integer), the bound of one run of the
// command; two minutes when absent.
func New(cfg map[string]any) (domain.TrackerAdapter, error) {
	command := typeutil.ExtractStringSlice(cfg["graph_command"])
	if len(command) == 0 || strings.TrimSpace(command[0]) == "" {
		return nil, payload("missing required config key: graph_command (a list: the command and its arguments)")
	}
	stateFile, fault := typeutil.StringField(cfg, "state_file")
	if fault != nil {
		return nil, payload(fault.Error())
	}
	if strings.TrimSpace(stateFile) == "" {
		return nil, payload("missing required config key: state_file")
	}
	timeout := defaultCommandTimeout
	if raw, ok := cfg["command_timeout_ms"]; ok && raw != nil {
		ms, err := strconv.Atoi(fmt.Sprint(raw))
		if err != nil || ms <= 0 {
			return nil, payload(fmt.Sprintf("command_timeout_ms must be a positive integer, not %v", raw))
		}
		timeout = time.Duration(ms) * time.Millisecond
	}
	states, err := issuekit.TrackerStatesFromConfig(cfg)
	if err != nil {
		return nil, err
	}
	return &Adapter{
		StateSource: issuekit.NewStateSource(states),
		command:     command,
		timeout:     timeout,
		live:        newLiveFile(stateFile),
		run:         runCommand,
	}, nil
}

func payload(msg string) error {
	return &domain.TrackerError{Kind: domain.ErrTrackerPayload, Message: msg}
}

func runCommand(ctx context.Context, argv []string) ([]byte, error) {
	cmd := exec.CommandContext(ctx, argv[0], argv[1:]...) //nolint:gosec // G204: the workflow's own graph command
	var stdout, stderr bytes.Buffer
	result, err := procutil.RunCapture(ctx, cmd, procutil.DefaultStopGrace, procutil.CaptureParams{Stdout: &stdout, Stderr: &stderr})
	if err == nil {
		err = result.WaitErr
	}
	if err == nil && ctx.Err() != nil {
		err = ctx.Err()
	}
	if err != nil {
		msg := strings.TrimSpace(stderr.String())
		if len(msg) > 2000 {
			msg = msg[len(msg)-2000:]
		}
		return nil, fmt.Errorf("%w: %s", err, msg)
	}
	return stdout.Bytes(), nil
}

// SetMetrics installs the metrics sink for tracker calls.
func (a *Adapter) SetMetrics(m domain.Metrics) { a.metrics = m }

// Identifier is a story's identifier: its plan key with "/" written as
// "--". A change name and a story id are kebab-case with single hyphens,
// so the mapping goes back unambiguously.
func Identifier(planKey string) string { return strings.Replace(planKey, "/", "--", 1) }

// refresh runs the graph command and replaces the stories it read. A
// failure keeps nothing new and returns a transport error: the store could
// not be read, so no story can be shown to be approved.
func (a *Adapter) refresh(ctx context.Context) error {
	rctx, cancel := context.WithTimeout(ctx, a.timeout)
	defer cancel()
	out, err := a.run(rctx, a.command)
	if err != nil {
		return &domain.TrackerError{Kind: domain.ErrTrackerTransport,
			Message: "the plan graph command failed, so no story can be shown to be approved: " + err.Error(), Err: err}
	}
	g, err := plan.Decode(out)
	if err != nil {
		return &domain.TrackerError{Kind: domain.ErrTrackerPayload, Message: "the plan graph command printed no valid graph: " + err.Error(), Err: err}
	}
	if g.SchemaVersion < 3 {
		return payload(fmt.Sprintf("the plan graph is version %d; plan-store needs version 3, which carries each story's state", g.SchemaVersion))
	}
	nodes := map[string]plan.Node{}
	byIdent := map[string]string{}
	for _, n := range g.Nodes {
		if n.Kind == plan.KindStory {
			nodes[n.PlanKey] = n
			byIdent[Identifier(n.PlanKey)] = n.PlanKey
		}
	}
	blockers := map[string][]string{}
	for _, b := range g.Blocks {
		if _, ok := nodes[b.Blocked]; ok {
			if _, ok := nodes[b.Blocker]; ok {
				blockers[b.Blocked] = append(blockers[b.Blocked], b.Blocker)
			}
		}
	}
	a.mu.Lock()
	a.graph, a.nodes, a.blockers, a.byIdent = g, nodes, blockers, byIdent
	a.mu.Unlock()
	return nil
}

// PlanGraph returns the last graph the command printed, reading it first
// when none was read yet. Every comment this adapter holds is one Sortie
// wrote.
func (a *Adapter) PlanGraph(ctx context.Context) (plan.Graph, error) {
	var g plan.Graph
	err := trackermetrics.Track(a.metrics, "plan_graph", func() error {
		if err := a.ensure(ctx); err != nil {
			return err
		}
		a.mu.RLock()
		g = a.graph
		a.mu.RUnlock()
		return nil
	})
	return g, err
}

// ensure reads the graph when none was read yet.
func (a *Adapter) ensure(ctx context.Context) error {
	a.mu.RLock()
	have := a.nodes != nil
	a.mu.RUnlock()
	if have {
		return nil
	}
	return a.refresh(ctx)
}

// baseState is the tracker state the store gives a story: the release
// state only while it is approved.
func baseState(st domain.TrackerStates, n plan.Node) (string, error) {
	var name string
	switch n.State {
	case plan.StateApproved:
		name = st.Release
	case plan.StateDraft, plan.StateNeedsRevision:
		name = st.Backlog
	case plan.StateRetired, plan.StateCancelled:
		name = st.Cancel
	case plan.StateDelivered:
		name = st.Done
	default:
		return "", payload(fmt.Sprintf("%s: unknown state %q", n.PlanKey, n.State))
	}
	if name == "" {
		return "", payload("plan-store needs tracker.release_state, backlog_state, cancel_state and done_state")
	}
	return name, nil
}

// stateOf is a story's state: Sortie's own workflow state while the store
// approves it, else the state the store gives it. Caller holds a.mu and
// the live lock.
func (a *Adapter) stateOf(st domain.TrackerStates, live *liveState, n plan.Node) (string, error) {
	base, err := baseState(st, n)
	if err != nil {
		return "", err
	}
	if n.State == plan.StateApproved {
		if li := live.Issues[n.PlanKey]; li != nil && li.State != "" {
			return li.State, nil
		}
	}
	return base, nil
}

func (a *Adapter) labelsOf(live *liveState, n plan.Node) []string {
	var labels []string
	if n.Review != "" {
		labels = append(labels, plan.ReviewLabelPrefix+n.Review)
	}
	if n.Repository != "" {
		labels = append(labels, config.RepositoryLabelPrefix+n.Repository)
	}
	li := live.Issues[n.PlanKey]
	if li == nil {
		return labels
	}
	out := make([]string, 0, len(labels)+len(li.Labels))
	for _, l := range labels {
		removed := slices.ContainsFunc(li.Labels, func(w liveLabel) bool { return !w.Present && issuekit.SameLabel(l, w.Label) })
		if !removed {
			out = append(out, l)
		}
	}
	for _, w := range li.Labels {
		if w.Present && !slices.ContainsFunc(out, func(l string) bool { return issuekit.SameLabel(l, w.Label) }) {
			out = append(out, w.Label)
		}
	}
	return out
}

func (a *Adapter) issueOf(st domain.TrackerStates, live *liveState, n plan.Node, withComments bool) (domain.Issue, error) {
	state, err := a.stateOf(st, live, n)
	if err != nil {
		return domain.Issue{}, err
	}
	iss := domain.Issue{
		ID:          n.PlanKey,
		Identifier:  Identifier(n.PlanKey),
		Title:       n.Title,
		Description: n.Body,
		State:       state,
		Labels:      issuekit.NormalizeLabels(a.labelsOf(live, n)),
		BlockedBy:   []domain.BlockerRef{},
	}
	for _, key := range a.blockers[n.PlanKey] {
		b := a.nodes[key]
		bs, err := a.stateOf(st, live, b)
		if err != nil {
			return domain.Issue{}, err
		}
		iss.BlockedBy = append(iss.BlockedBy, domain.BlockerRef{ID: key, Identifier: Identifier(key), State: bs, PlanKey: key,
			Delivered: b.State == plan.StateDelivered})
	}
	if withComments {
		iss.Comments = commentsOf(live.Issues[n.PlanKey])
	}
	return iss, nil
}

func commentsOf(li *liveIssue) []domain.Comment {
	out := []domain.Comment{}
	if li == nil {
		return out
	}
	for _, c := range li.Comments {
		out = append(out, domain.Comment{ID: c.ID, Author: c.Author, Body: c.Body, CreatedAt: c.CreatedAt})
	}
	return out
}

// list returns the stories filter keeps, in plan key order.
func (a *Adapter) list(withComments bool, keep func(state string) bool) ([]domain.Issue, error) {
	st := a.TrackerStates()
	out := []domain.Issue{}
	err := a.live.with(func(live *liveState) (bool, error) {
		a.mu.RLock()
		defer a.mu.RUnlock()
		for _, key := range slices.Sorted(mapKeys(a.nodes)) {
			iss, err := a.issueOf(st, live, a.nodes[key], withComments)
			if err != nil {
				return false, err
			}
			if keep(iss.State) {
				out = append(out, iss)
			}
		}
		return false, nil
	})
	return out, err
}

func mapKeys[V any](m map[string]V) func(func(string) bool) {
	return func(yield func(string) bool) {
		for k := range m {
			if !yield(k) {
				return
			}
		}
	}
}

// FetchCandidateIssues reads the graph again and returns the stories in
// the configured active states. Comments are nil.
func (a *Adapter) FetchCandidateIssues(ctx context.Context) ([]domain.Issue, error) {
	var out []domain.Issue
	err := trackermetrics.Track(a.metrics, "fetch_candidates", func() error {
		active := typeutil.LowerSet(a.TrackerStates().Active)
		if len(active) == 0 {
			out = []domain.Issue{}
			return nil
		}
		if err := a.refresh(ctx); err != nil {
			return err
		}
		var err error
		out, err = a.list(false, func(s string) bool { _, ok := active[strings.ToLower(s)]; return ok })
		return err
	})
	return out, err
}

func notFound(id string) error {
	return &domain.TrackerError{Kind: domain.ErrTrackerNotFound, Message: "no story in the plan graph: " + id}
}

// FetchIssueByID returns one story, with its comments.
func (a *Adapter) FetchIssueByID(ctx context.Context, issueID string) (domain.Issue, error) {
	var out domain.Issue
	err := trackermetrics.Track(a.metrics, "fetch_issue", func() error {
		if err := a.ensure(ctx); err != nil {
			return err
		}
		st := a.TrackerStates()
		return a.live.with(func(live *liveState) (bool, error) {
			a.mu.RLock()
			defer a.mu.RUnlock()
			n, ok := a.nodes[issueID]
			if !ok {
				return false, notFound(issueID)
			}
			var err error
			out, err = a.issueOf(st, live, n, true)
			return false, err
		})
	})
	return out, err
}

// FetchIssuesByStates returns the stories in states, ignoring letter case.
func (a *Adapter) FetchIssuesByStates(ctx context.Context, states []string) ([]domain.Issue, error) {
	var out []domain.Issue
	err := trackermetrics.Track(a.metrics, "fetch_by_states", func() error {
		want := typeutil.LowerSet(states)
		if len(want) == 0 {
			out = []domain.Issue{}
			return nil
		}
		if err := a.ensure(ctx); err != nil {
			return err
		}
		var err error
		out, err = a.list(false, func(s string) bool { _, ok := want[strings.ToLower(s)]; return ok })
		return err
	})
	return out, err
}

// FetchIssueStatesByIDs returns each known story's state.
func (a *Adapter) FetchIssueStatesByIDs(ctx context.Context, issueIDs []string) (map[string]string, error) {
	var out map[string]string
	err := trackermetrics.Track(a.metrics, "fetch_states_by_ids", func() error {
		got, err := a.statesAndLabels(ctx, issueIDs)
		if err != nil {
			return err
		}
		out = make(map[string]string, len(got))
		for id, s := range got {
			out[id] = s.State
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// FetchIssueStatesAndLabelsByIDs returns each known story's state and labels.
func (a *Adapter) FetchIssueStatesAndLabelsByIDs(ctx context.Context, issueIDs []string) (map[string]domain.IssueStateAndLabels, error) {
	var out map[string]domain.IssueStateAndLabels
	err := trackermetrics.Track(a.metrics, "fetch_states", func() error {
		var err error
		out, err = a.statesAndLabels(ctx, issueIDs)
		return err
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (a *Adapter) statesAndLabels(ctx context.Context, issueIDs []string) (map[string]domain.IssueStateAndLabels, error) {
	out := map[string]domain.IssueStateAndLabels{}
	if len(issueIDs) == 0 {
		return out, nil
	}
	err := func() error {
		if err := a.ensure(ctx); err != nil {
			return err
		}
		st := a.TrackerStates()
		return a.live.with(func(live *liveState) (bool, error) {
			a.mu.RLock()
			defer a.mu.RUnlock()
			for _, id := range issueIDs {
				n, ok := a.nodes[id]
				if !ok {
					continue
				}
				iss, err := a.issueOf(st, live, n, false)
				if err != nil {
					return false, err
				}
				out[id] = domain.IssueStateAndLabels{State: iss.State, Labels: iss.Labels}
			}
			return false, nil
		})
	}()
	if err != nil {
		return nil, err
	}
	return out, nil
}

// FetchIssueStatesByIdentifiers returns each known story's state by its
// identifier.
func (a *Adapter) FetchIssueStatesByIdentifiers(ctx context.Context, identifiers []string) (map[string]string, error) {
	var out map[string]string
	err := trackermetrics.Track(a.metrics, "fetch_states_by_identifiers", func() error {
		if err := a.ensure(ctx); err != nil {
			return err
		}
		a.mu.RLock()
		ids := make([]string, 0, len(identifiers))
		keyOf := map[string]string{}
		for _, ident := range identifiers {
			if key, ok := a.byIdent[ident]; ok {
				ids = append(ids, key)
				keyOf[key] = ident
			}
		}
		a.mu.RUnlock()
		got, err := a.statesAndLabels(ctx, ids)
		if err != nil {
			return err
		}
		out = make(map[string]string, len(got))
		for key, s := range got {
			out[keyOf[key]] = s.State
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// FetchIssueComments returns the story's comments, oldest first.
func (a *Adapter) FetchIssueComments(ctx context.Context, issueID string) ([]domain.Comment, error) {
	var out []domain.Comment
	err := trackermetrics.Track(a.metrics, "fetch_comments", func() error {
		if err := a.ensure(ctx); err != nil {
			return err
		}
		return a.live.with(func(live *liveState) (bool, error) {
			a.mu.RLock()
			defer a.mu.RUnlock()
			if _, ok := a.nodes[issueID]; !ok {
				return false, notFound(issueID)
			}
			out = commentsOf(live.Issues[issueID])
			return false, nil
		})
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// TransitionIssue records Sortie's workflow state for an approved story.
// A move to the backlog or the cancel state is a person's decision, made
// with a signed record in the store, and is refused.
func (a *Adapter) TransitionIssue(ctx context.Context, issueID string, targetState string) error {
	return trackermetrics.Track(a.metrics, "transition", func() error {
		if err := a.ensure(ctx); err != nil {
			return err
		}
		st := a.TrackerStates()
		for _, decided := range []string{st.Backlog, st.Cancel} {
			if decided != "" && strings.EqualFold(targetState, decided) {
				return payload(fmt.Sprintf("%s: moving a story to %s is a person's decision; sign it in the spec store "+
					"with planlib decide", issueID, targetState))
			}
		}
		a.mu.RLock()
		_, ok := a.nodes[issueID]
		a.mu.RUnlock()
		if !ok {
			return notFound(issueID)
		}
		return a.live.with(func(live *liveState) (bool, error) {
			live.issue(issueID).State = targetState
			return true, nil
		})
	})
}

// CommentIssue appends a comment to the story's live state.
func (a *Adapter) CommentIssue(ctx context.Context, issueID string, text string) error {
	return trackermetrics.Track(a.metrics, "comment", func() error {
		if err := a.ensure(ctx); err != nil {
			return err
		}
		a.mu.RLock()
		_, ok := a.nodes[issueID]
		a.mu.RUnlock()
		if !ok {
			return notFound(issueID)
		}
		return a.live.with(func(live *liveState) (bool, error) {
			live.NextID++
			li := live.issue(issueID)
			li.Comments = append(li.Comments, liveComment{
				ID: strconv.Itoa(live.NextID), Author: commentAuthor, Body: text,
				CreatedAt: time.Now().UTC().Format(time.RFC3339Nano),
			})
			return true, nil
		})
	})
}

// AddLabel records the label on the story.
func (a *Adapter) AddLabel(ctx context.Context, issueID string, label string) error {
	return trackermetrics.Track(a.metrics, "add_label", func() error {
		return issuekit.AddIssueLabel(ctx, label, a.labelOps(ctx, issueID))
	})
}

// RemoveLabel removes every label of the story that names label, ignoring
// letter case.
func (a *Adapter) RemoveLabel(ctx context.Context, issueID string, label string) error {
	return trackermetrics.Track(a.metrics, "remove_label", func() error {
		return issuekit.RemoveIssueLabel(ctx, label, a.labelOps(ctx, issueID))
	})
}

func (a *Adapter) labelOps(ctx context.Context, issueID string) issuekit.IssueLabelOps {
	return issuekit.IssueLabelOps{
		Read: func(_ context.Context) ([]issuekit.IssueLabel, error) {
			labels, err := a.labelsAfter(ctx, issueID, nil)
			if err != nil {
				return nil, err
			}
			out := make([]issuekit.IssueLabel, len(labels))
			for i, l := range labels {
				out[i] = issuekit.IssueLabel{Name: l}
			}
			return out, nil
		},
		Add: func(_ context.Context, label string) (issuekit.LabelWrite, error) {
			labels, err := a.labelsAfter(ctx, issueID, []liveLabel{{Label: label, Present: true}})
			return issuekit.LabelWrite{After: labels, Reported: err == nil}, err
		},
		Remove: func(_ context.Context, labels []issuekit.IssueLabel) (issuekit.LabelWrite, error) {
			writes := make([]liveLabel, len(labels))
			for i, l := range labels {
				writes[i] = liveLabel{Label: l.Name}
			}
			after, err := a.labelsAfter(ctx, issueID, writes)
			return issuekit.LabelWrite{After: after, Reported: err == nil}, err
		},
	}
}

func (a *Adapter) labelsAfter(ctx context.Context, issueID string, writes []liveLabel) ([]string, error) {
	if err := a.ensure(ctx); err != nil {
		return nil, err
	}
	var out []string
	err := a.live.with(func(live *liveState) (bool, error) {
		a.mu.RLock()
		defer a.mu.RUnlock()
		n, ok := a.nodes[issueID]
		if !ok {
			return false, notFound(issueID)
		}
		li := live.issue(issueID)
		for _, w := range writes {
			i := slices.IndexFunc(li.Labels, func(e liveLabel) bool { return issuekit.SameLabel(e.Label, w.Label) })
			if i >= 0 {
				li.Labels[i] = w
			} else {
				li.Labels = append(li.Labels, w)
			}
		}
		out = a.labelsOf(live, n)
		return len(writes) > 0, nil
	})
	return out, err
}

// FindIssueByPlanKey returns the story whose plan key is planKey: in this
// adapter a story's ID is its plan key.
func (a *Adapter) FindIssueByPlanKey(ctx context.Context, planKey string) (domain.PlanIssue, error) {
	issues, err := a.ListPlanIssues(ctx, false)
	if err != nil {
		return domain.PlanIssue{}, err
	}
	for _, i := range issues {
		if i.PlanKey == planKey {
			return i, nil
		}
	}
	return domain.PlanIssue{}, notFound(planKey)
}

// ListPlanIssues returns every story of the graph.
func (a *Adapter) ListPlanIssues(ctx context.Context, _ bool) ([]domain.PlanIssue, error) {
	if err := a.ensure(ctx); err != nil {
		return nil, err
	}
	issues, err := a.list(false, func(string) bool { return true })
	if err != nil {
		return nil, err
	}
	out := make([]domain.PlanIssue, 0, len(issues))
	for _, i := range issues {
		blocked := []string{}
		for _, b := range i.BlockedBy {
			blocked = append(blocked, b.ID)
		}
		out = append(out, domain.PlanIssue{ID: i.ID, Identifier: i.Identifier, PlanKey: i.ID, Kind: domain.IssueKindStory,
			Title: i.Title, State: i.State, BlockedBy: blocked, Labels: i.Labels})
	}
	return out, nil
}
