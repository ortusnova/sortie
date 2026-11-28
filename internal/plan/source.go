package plan

import "context"

// GraphSource is a tracker that reads its stories from a plan graph. Its
// kind declares registry.TrackerMeta.PlanGraphSource.
//
// Every comment such a tracker holds on a story was posted by Sortie:
// nothing else writes comments to it. A mirror relies on that, and posts
// each of them to the story's mirror issue.
type GraphSource interface {
	// PlanGraph returns the graph the tracker last read its stories from.
	PlanGraph(ctx context.Context) (Graph, error)
}
