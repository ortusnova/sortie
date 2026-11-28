package persistence

import (
	"context"
	"testing"
)

// Comments get increasing sequence numbers in the order they are found,
// a comment found twice keeps its first row, and a posted comment leaves
// the unposted list.
func TestMirrorComments_OwedInOrderUntilPosted(t *testing.T) {
	t.Parallel()
	s := openTestStore(t)
	ctx := context.Background()
	migrateOrFatal(t, s)

	n, err := s.AddMirrorComments(ctx, "m", []NewMirrorComment{
		{Key: "decision:c1:p", PlanKey: "a/x", Body: "withdrawn"},
		{Key: "tracker:a/x:1", PlanKey: "a/x", Body: "parked"},
	}, false)
	if err != nil || n != 2 {
		t.Fatalf("added %d, %v; want 2", n, err)
	}
	n, err = s.AddMirrorComments(ctx, "m", []NewMirrorComment{
		{Key: "tracker:a/x:1", PlanKey: "a/x", Body: "changed"},
		{Key: "tracker:a/x:2", PlanKey: "a/x", Body: "resumed"},
	}, false)
	if err != nil || n != 1 {
		t.Fatalf("added %d, %v; want only the new comment", n, err)
	}
	got, err := s.UnpostedMirrorComments(ctx, "m")
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 3 || got[0].Key != "decision:c1:p" || got[1].Body != "parked" || got[2].Seq != 3 {
		t.Fatalf("unposted = %+v", got)
	}
	if err := s.SetMirrorCommentStatus(ctx, "m", "decision:c1:p", MirrorCommentPosting); err != nil {
		t.Fatal(err)
	}
	if err := s.SetMirrorCommentStatus(ctx, "m", "tracker:a/x:1", MirrorCommentPosted); err != nil {
		t.Fatal(err)
	}
	got, _ = s.UnpostedMirrorComments(ctx, "m")
	if len(got) != 2 || got[0].Status != MirrorCommentPosting {
		t.Fatalf("unposted after posting = %+v", got)
	}
	keys, err := s.MirrorCommentKeys(ctx, "m")
	if err != nil || keys["tracker:a/x:1"] != MirrorCommentPosted || len(keys) != 3 {
		t.Fatalf("keys = %v, %v", keys, err)
	}
	other, _ := s.UnpostedMirrorComments(ctx, "other")
	if len(other) != 0 {
		t.Errorf("another mirror sees %v", other)
	}
}

// A baseline records the comments as posted and marks the mirror, at once.
func TestMirrorComments_BaselineRecordsPosted(t *testing.T) {
	t.Parallel()
	s := openTestStore(t)
	ctx := context.Background()
	migrateOrFatal(t, s)

	if ok, err := s.MirrorBaselined(ctx, "m"); ok || err != nil {
		t.Fatalf("baselined before any pass = %v, %v", ok, err)
	}
	if _, err := s.AddMirrorComments(ctx, "m", []NewMirrorComment{{Key: "decision:c1:p", PlanKey: "a/x", Body: "old"}}, true); err != nil {
		t.Fatal(err)
	}
	if ok, err := s.MirrorBaselined(ctx, "m"); !ok || err != nil {
		t.Fatalf("baselined = %v, %v; want true", ok, err)
	}
	got, _ := s.UnpostedMirrorComments(ctx, "m")
	if len(got) != 0 {
		t.Errorf("baseline left %v owed", got)
	}
	if err := s.DeleteMirrorComment(ctx, "m", "decision:c1:p"); err != nil {
		t.Fatal(err)
	}
	if keys, _ := s.MirrorCommentKeys(ctx, "m"); len(keys) != 0 {
		t.Errorf("keys after delete = %v", keys)
	}
}
