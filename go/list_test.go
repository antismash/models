package asmodels_test

import (
	"errors"
	"fmt"
	"slices"
	"testing"

	"go.kblin.dev/asmodels"
)

func TestListNoticesAndControls(t *testing.T) {
	store, _ := newStore(t)
	for _, name := range []string{"b", "a"} {
		if err := store.SaveNotice(t.Context(), asmodels.NewNotice(name, asmodels.NoticeInfo, "", "")); err != nil {
			t.Fatal(err)
		}
		if err := store.SaveControl(t.Context(), asmodels.NewControl("worker-"+name, 4, "1ced7ea")); err != nil {
			t.Fatal(err)
		}
	}

	if got, err := store.NoticeIDs(t.Context()); err != nil || !slices.Equal(got, []string{"a", "b"}) {
		t.Errorf("NoticeIDs() = %v, %v", got, err)
	}
	if got, err := store.ControlNames(t.Context()); err != nil || !slices.Equal(got, []string{"worker-a", "worker-b"}) {
		t.Errorf("ControlNames() = %v, %v", got, err)
	}
}

func TestQueueNames(t *testing.T) {
	store, server := newStore(t)
	server.HSet("jobs:2026-12-26", "bacteria-1", "done") // statistics, not a queue
	want := []string{"jobs:waiting:alice@example.org", "jobs:waiting:bob@example.org"}
	for i, name := range append(want, "jobs:queued") {
		if err := store.Queue(name).Push(t.Context(), asmodels.NewJob(fmt.Sprintf("bacteria-%d", i))); err != nil {
			t.Fatal(err)
		}
	}

	if got, err := store.QueueNames(t.Context(), "jobs:waiting:"); err != nil || !slices.Equal(got, want) {
		t.Errorf("QueueNames(jobs:waiting:) = %v, %v, want %v", got, err, want)
	}
	want = append([]string{"jobs:queued"}, want...)
	if got, err := store.QueueNames(t.Context(), "jobs:"); err != nil || !slices.Equal(got, want) {
		t.Errorf("QueueNames(jobs:) = %v, %v, want %v", got, err, want)
	}
}

func TestDeleteNotice(t *testing.T) {
	store, _ := newStore(t)
	if err := store.SaveNotice(t.Context(), asmodels.NewNotice("a", asmodels.NoticeInfo, "", "")); err != nil {
		t.Fatal(err)
	}

	if err := store.DeleteNotice(t.Context(), "a"); err != nil {
		t.Fatal(err)
	}
	if _, err := store.LoadNotice(t.Context(), "a"); !errors.Is(err, asmodels.ErrNotFound) {
		t.Errorf("loading a deleted notice: error = %v, want ErrNotFound", err)
	}
	if err := store.DeleteNotice(t.Context(), "a"); !errors.Is(err, asmodels.ErrNotFound) {
		t.Errorf("deleting it again: error = %v, want ErrNotFound", err)
	}
}

func TestQueuePushFront(t *testing.T) {
	store, _ := newStore(t)
	queue := store.Queue("jobs:queued")
	if err := queue.Push(t.Context(), asmodels.NewJob("bacteria-1")); err != nil {
		t.Fatal(err)
	}
	if err := queue.PushFront(t.Context(), asmodels.NewJob("bacteria-urgent")); err != nil {
		t.Fatal(err)
	}

	if id, err := queue.Peek(t.Context()); err != nil || id != "bacteria-urgent" {
		t.Errorf("Peek() = %q, %v, want bacteria-urgent", id, err)
	}
}
