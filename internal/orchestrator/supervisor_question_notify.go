package orchestrator

import (
	"context"
	"log/slog"
	"slices"
	"strings"

	"github.com/sortie-ai/sortie/internal/domain"
	"github.com/sortie-ai/sortie/internal/redact"
)

// personQuestionKinds are the question kinds classed for a person: only
// a person holds a credential or a key, approves, or decides for the
// operator. A question of another kind is the supervisor's to follow, so
// no person is notified of it.
var personQuestionKinds = []string{"credential", "key", "approval", "decision"}

// forPerson reports whether f is a question classed for a person.
func (f *PlatformFault) forPerson() bool {
	return f.Class == PlatformFaultClassSupervisorQuestion && slices.Contains(personQuestionKinds, f.QuestionKind)
}

// questionHoldState returns the tracker state Sortie last knew issueID
// in, the state a question that takes it now was raised in; empty when
// it knows none, which the first observation fills.
func questionHoldState(state *State, issueID string) string {
	if p := state.Parked[issueID]; p != nil && p.ParkedState != "" {
		return p.ParkedState
	}
	if r := state.RetryAttempts[issueID]; r != nil {
		return r.IssueIdentity.State
	}
	return ""
}

// questionNotification builds the question event t of f, which holds
// holds. closed is how it closed, empty on question.for_person.
func questionNotification(t domain.EventType, f *PlatformFault, holds []PlatformFaultHold, closed string) domain.Notification {
	var envelope domain.NotificationEnvelope
	stories := make([]string, 0, len(holds))
	for _, h := range holds {
		stories = append(stories, h.Identifier)
	}
	if len(holds) > 0 {
		envelope.IssueID, envelope.Identifier, envelope.DisplayID = holds[0].IssueID, holds[0].Identifier, holds[0].DisplayID
	}
	facts := domain.QuestionFacts{
		QuestionID: f.ID,
		Kind:       f.QuestionKind,
		RaisedBy:   f.RaisedBy,
		Stories:    stories,
		Closed:     closed,
	}
	if f.Action != nil {
		facts.Text, facts.Where = redact.Mask(f.Action.Action), redact.Mask(f.Action.Where)
	}
	return orchestratorNotification(t, "", envelope, facts)
}

// publishQuestionEvent publishes the question event t of f, which holds
// holds, when f is a question classed for a person; closed is how it
// closed, empty on question.for_person.
func (o *Orchestrator) publishQuestionEvent(ctx context.Context, t domain.EventType, f *PlatformFault, holds []PlatformFaultHold, closed string) {
	if !f.forPerson() {
		return
	}
	log := o.logger.With(slog.String("platform_fault_id", f.ID), slog.String("question_kind", f.QuestionKind))
	if o.router == nil {
		return
	}
	delivery := o.router.Route(questionNotification(t, f, holds, closed))
	if delivery.Empty() {
		log.Info("question event had no destination", slog.String("event_type", string(t)))
		return
	}
	deliverDetached(ctx, &o.state.TrackerOpsWg, delivery, log, func(received bool, err error) {
		if received && err != nil {
			log.Warn("question tracker comment failed", slog.String("event_type", string(t)), slog.Any("error", err))
		}
	})
}

// reconcileQuestionHold evaluates one story hold on a supervisor question
// against its observed tracker state. A story observed in a configured
// terminal state releases immediately even when h.State has not yet been
// initialized; otherwise an empty h.State backfills the observed
// non-terminal state, and any later move out of h.State releases the
// hold.
func reconcileQuestionHold(h PlatformFaultHold, observed string, terminalStates []string) (next PlatformFaultHold, keep, backfilled bool) {
	switch {
	case observed == "":
		return h, true, false
	case isTerminalState(observed, terminalStates):
		return h, false, false
	case h.State == "":
		h.State = observed
		return h, true, true
	case strings.EqualFold(observed, h.State):
		return h, true, false
	default:
		return h, false, false
	}
}
