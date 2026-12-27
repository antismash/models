package asmodels_test

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/valkey-io/valkey-go"

	"go.kblin.dev/asmodels"
)

// newStore creates a Store on an empty database in memory.
func newStore(t *testing.T) (*asmodels.Store, *miniredis.Miniredis) {
	t.Helper()
	server := miniredis.RunT(t)
	client, err := valkey.NewClient(valkey.ClientOption{
		InitAddress: []string{server.Addr()},
		// miniredis has no client-side caching and looks like a cluster.
		DisableCache:      true,
		ForceSingleClient: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	return asmodels.NewStore(client), server
}

func TestSaveJob(t *testing.T) {
	store, _ := newStore(t)
	want := asmodels.NewJob("bacteria-new")
	want.Email = "alice@example.org"
	want.RreCutoff = new(25.5)

	if err := store.SaveJob(t.Context(), want); err != nil {
		t.Fatal(err)
	}

	got, err := store.LoadJob(t.Context(), want.ID)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("loaded %+v, want %+v", got, want)
	}
}

func TestSaveJobClearsUnsetFields(t *testing.T) {
	store, _ := newStore(t)
	job := asmodels.NewJob("bacteria-new")
	job.Dispatcher = "worker-1"
	job.Asf = new(true)
	if err := store.SaveJob(t.Context(), job); err != nil {
		t.Fatal(err)
	}

	job.Dispatcher = ""
	job.Asf = nil
	if err := store.SaveJob(t.Context(), job); err != nil {
		t.Fatal(err)
	}

	got, err := store.LoadJob(t.Context(), job.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Dispatcher != "" || got.Asf != nil {
		t.Errorf("Dispatcher, Asf = %q, %v, want both unset", got.Dispatcher, got.Asf)
	}
}

func TestSaveJobKeepsUnknownFields(t *testing.T) {
	store, server := newStore(t)
	job := asmodels.NewJob("bacteria-new")
	server.HSet(job.Key(), "from_the_future", "True")

	if err := store.SaveJob(t.Context(), job); err != nil {
		t.Fatal(err)
	}

	if got := server.HGet(job.Key(), "from_the_future"); got != "True" {
		t.Errorf("from_the_future = %q, want True", got)
	}
}

func TestLoadErrors(t *testing.T) {
	store, server := newStore(t)
	server.HSet("job:bacteria-broken", "state", "bored")

	if _, err := store.LoadJob(t.Context(), "bacteria-missing"); !errors.Is(err, asmodels.ErrNotFound) {
		t.Errorf("missing job: error = %v, want ErrNotFound", err)
	}
	if _, err := store.LoadJob(t.Context(), "bacteria-broken"); !errors.Is(err, asmodels.ErrInvalid) {
		t.Errorf("broken job: error = %v, want ErrInvalid", err)
	}

	server.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	_, err := store.LoadJob(ctx, "bacteria-broken")
	if err == nil || errors.Is(err, asmodels.ErrNotFound) || errors.Is(err, asmodels.ErrInvalid) {
		t.Errorf("no connection: error = %v, want neither ErrNotFound nor ErrInvalid", err)
	}
}

func TestNoticeExpires(t *testing.T) {
	store, server := newStore(t)
	want := asmodels.NewNotice("maintenance", asmodels.NoticeInfo, "Maintenance", "Down on Friday")
	if err := store.SaveNotice(t.Context(), want); err != nil {
		t.Fatal(err)
	}

	server.FastForward(6 * 24 * time.Hour)
	if got, err := store.LoadNotice(t.Context(), want.ID); err != nil || got != want {
		t.Errorf("after 6 days: got %+v, %v, want %+v", got, err, want)
	}
	server.FastForward(24 * time.Hour)
	if _, err := store.LoadNotice(t.Context(), want.ID); !errors.Is(err, asmodels.ErrNotFound) {
		t.Errorf("after a week: error = %v, want ErrNotFound", err)
	}
}

func TestControlExpiresUnlessKeptAlive(t *testing.T) {
	store, server := newStore(t)
	want := asmodels.NewControl("worker-1", 4, "1ced7ea")
	if err := store.SaveControl(t.Context(), want); err != nil {
		t.Fatal(err)
	}

	server.FastForward(asmodels.ControlTimeout - time.Second)
	if err := store.KeepControlAlive(t.Context(), want.Name); err != nil {
		t.Fatal(err)
	}
	server.FastForward(asmodels.ControlTimeout - time.Second)
	if got, err := store.LoadControl(t.Context(), want.Name); err != nil || got != want {
		t.Errorf("kept alive: got %+v, %v, want %+v", got, err, want)
	}

	server.FastForward(time.Second)
	if _, err := store.LoadControl(t.Context(), want.Name); !errors.Is(err, asmodels.ErrNotFound) {
		t.Errorf("expired: error = %v, want ErrNotFound", err)
	}
	if err := store.KeepControlAlive(t.Context(), want.Name); !errors.Is(err, asmodels.ErrNotFound) {
		t.Errorf("keeping an expired control alive: error = %v, want ErrNotFound", err)
	}
}

func TestLoadControlWithOtherName(t *testing.T) {
	store, server := newStore(t)
	server.HSet("control:worker-1", "name", "worker-2")

	if _, err := store.LoadControl(t.Context(), "worker-1"); !errors.Is(err, asmodels.ErrInvalid) {
		t.Errorf("error = %v, want ErrInvalid", err)
	}
}

func TestQueue(t *testing.T) {
	store, _ := newStore(t)
	queue := store.Queue("jobs:queued")

	if id, err := queue.Peek(t.Context()); err != nil || id != "" {
		t.Errorf("Peek() on an empty queue = %q, %v", id, err)
	}
	for _, id := range []string{"bacteria-1", "bacteria-2", "bacteria-3"} {
		if err := queue.Push(t.Context(), asmodels.NewJob(id)); err != nil {
			t.Fatal(err)
		}
	}

	if id, err := queue.Peek(t.Context()); err != nil || id != "bacteria-1" {
		t.Errorf("Peek() = %q, %v, want bacteria-1", id, err)
	}
	if n, err := queue.Len(t.Context()); err != nil || n != 3 {
		t.Errorf("Len() = %d, %v, want 3", n, err)
	}
	if removed, err := queue.Remove(t.Context(), "bacteria-2"); err != nil || !removed {
		t.Errorf("Remove() = %v, %v, want true", removed, err)
	}
	if removed, err := queue.Remove(t.Context(), "bacteria-2"); err != nil || removed {
		t.Errorf("Remove() again = %v, %v, want false", removed, err)
	}
	checkJobIDs(t, queue, "bacteria-3", "bacteria-1")
	if _, err := store.LoadJob(t.Context(), "bacteria-2"); err != nil {
		t.Errorf("the removed job itself is gone: %v", err)
	}
}

func TestQueueMove(t *testing.T) {
	store, _ := newStore(t)
	waiting, queued := store.Queue("jobs:waiting:alice"), store.Queue("jobs:queued")
	job := asmodels.NewJob("bacteria-1")
	if err := waiting.Push(t.Context(), job); err != nil {
		t.Fatal(err)
	}

	job.SetState(asmodels.JobQueued)
	if err := waiting.Move(t.Context(), job, queued); err != nil {
		t.Fatal(err)
	}

	checkJobIDs(t, waiting)
	checkJobIDs(t, queued, "bacteria-1")
	if got, err := store.LoadJob(t.Context(), job.ID); err != nil || got.State != asmodels.JobQueued {
		t.Errorf("State = %q, %v, want queued", got.State, err)
	}
}

func TestQueueMoveKeepsOtherJobs(t *testing.T) {
	store, _ := newStore(t)
	source, target := store.Queue("jobs:running"), store.Queue("jobs:completed")
	for _, id := range []string{"bacteria-1", "bacteria-2", "bacteria-3"} {
		if err := source.Push(t.Context(), asmodels.NewJob(id)); err != nil {
			t.Fatal(err)
		}
	}
	if err := source.Move(t.Context(), asmodels.NewJob("bacteria-2"), target); err != nil {
		t.Fatal(err)
	}
	checkJobIDs(t, source, "bacteria-3", "bacteria-1")
	checkJobIDs(t, target, "bacteria-2")
}

func TestQueueMoveClearsUnsetFields(t *testing.T) {
	store, _ := newStore(t)
	source, target := store.Queue("jobs:running"), store.Queue("jobs:queued")
	job := asmodels.NewJob("bacteria-1")
	job.Dispatcher = "worker"
	if err := source.Push(t.Context(), job); err != nil {
		t.Fatal(err)
	}
	job.Dispatcher = ""
	if err := source.Move(t.Context(), job, target); err != nil {
		t.Fatal(err)
	}
	if got, err := store.LoadJob(t.Context(), job.ID); err != nil || got.Dispatcher != "" {
		t.Errorf("Dispatcher = %q, %v, want none", got.Dispatcher, err)
	}
}

// Someone else has taken the job in the meantime, e.g. to cancel it.
func TestQueueMoveWithoutTheJob(t *testing.T) {
	store, _ := newStore(t)
	waiting, queued, failed := store.Queue("jobs:waiting:alice"), store.Queue("jobs:queued"), store.Queue("jobs:failed")
	job := asmodels.NewJob("bacteria-1")
	job.SetState(asmodels.JobFailed)
	if err := failed.Push(t.Context(), job); err != nil {
		t.Fatal(err)
	}

	job.SetState(asmodels.JobQueued)
	if err := waiting.Move(t.Context(), job, queued); !errors.Is(err, asmodels.ErrNotQueued) {
		t.Errorf("Move() = %v, want ErrNotQueued", err)
	}
	checkJobIDs(t, queued)
	checkJobIDs(t, failed, "bacteria-1")
	if got, err := store.LoadJob(t.Context(), job.ID); err != nil || got.State != asmodels.JobFailed {
		t.Errorf("State = %q, %v, want still failed", got.State, err)
	}
}

func TestQueueMoveNotQueuedWithInvalidJobKey(t *testing.T) {
	store, server := newStore(t)
	source, target := store.Queue("jobs:running"), store.Queue("jobs:completed")
	job := asmodels.NewJob("bacteria-1")
	server.Set(job.Key(), "some text")

	if err := source.Move(t.Context(), job, target); !errors.Is(err, asmodels.ErrNotQueued) {
		t.Errorf("Move() = %v, want ErrNotQueued", err)
	}
	checkJobIDs(t, target)
}

func TestQueueMoveToMissingJobKey(t *testing.T) {
	store, server := newStore(t)
	source := store.Queue("jobs:running")
	job := asmodels.NewJob("bacteria-1")
	if err := source.Push(t.Context(), job); err != nil {
		t.Fatal(err)
	}
	server.Del(job.Key())

	if err := source.Move(t.Context(), job, store.Queue(job.Key())); err == nil {
		t.Error("Move() succeeded, want an error")
	}
	checkJobIDs(t, source, job.ID)
	if server.Exists(job.Key()) {
		t.Error("Move() created a queue at the job key")
	}
}

func TestQueueMoveToSomethingElse(t *testing.T) {
	store, server := newStore(t)
	server.Set("not-a-queue", "some text")
	source := store.Queue("jobs:running")
	job := asmodels.NewJob("bacteria-1")
	if err := source.Push(t.Context(), job); err != nil {
		t.Fatal(err)
	}

	job.SetState(asmodels.JobDone)
	if err := source.Move(t.Context(), job, store.Queue("not-a-queue")); err == nil {
		t.Error("Move() succeeded, want an error")
	}
	checkJobIDs(t, source, "bacteria-1")
	if got, err := store.LoadJob(t.Context(), job.ID); err != nil || got.State != asmodels.JobCreated {
		t.Errorf("State = %q, %v, want still created", got.State, err)
	}
}

func TestQueueMoveJobKeyHoldsSomethingElse(t *testing.T) {
	store, server := newStore(t)
	source, target := store.Queue("jobs:running"), store.Queue("jobs:completed")
	job := asmodels.NewJob("bacteria-1")
	if err := source.Push(t.Context(), job); err != nil {
		t.Fatal(err)
	}
	server.Del(job.Key())
	server.Set(job.Key(), "some text")

	if err := source.Move(t.Context(), job, target); err == nil {
		t.Error("Move() succeeded, want an error")
	}
	checkJobIDs(t, source, "bacteria-1")
	checkJobIDs(t, target)
}

func TestQueueMoveToAnotherStore(t *testing.T) {
	storeA, _ := newStore(t)
	storeB, _ := newStore(t)
	source, target := storeA.Queue("jobs:waiting"), storeB.Queue("jobs:queued")
	job := asmodels.NewJob("bacteria-1")
	if err := source.Push(t.Context(), job); err != nil {
		t.Fatal(err)
	}

	if err := source.Move(t.Context(), job, target); err == nil {
		t.Error("Move() succeeded, want an error")
	}
	checkJobIDs(t, source, "bacteria-1")
}

func TestJobWithoutIDCannotBeQueued(t *testing.T) {
	store, _ := newStore(t)
	queue := store.Queue("jobs:queued")

	if err := queue.Push(t.Context(), asmodels.NewJob("")); err == nil {
		t.Error("Push() succeeded, want an error")
	}
	checkJobIDs(t, queue)
}

func TestQueueReportsErrorsFromTransactions(t *testing.T) {
	store, server := newStore(t)
	server.Set("jobs:queued", "not a list")

	if err := store.Queue("jobs:queued").Push(t.Context(), asmodels.NewJob("bacteria-1")); err == nil {
		t.Error("Push() succeeded, want an error")
	}
}

func checkJobIDs(t *testing.T, queue asmodels.Queue, want ...string) {
	t.Helper()
	if got, err := queue.JobIDs(t.Context()); err != nil || !slices.Equal(got, want) {
		t.Errorf("%s has jobs %v, %v, want %v", queue.Name(), got, err, want)
	}
}
