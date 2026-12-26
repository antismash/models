package asmodels

import (
	"context"
	"errors"
	"fmt"

	"github.com/valkey-io/valkey-go"
)

// Queue is a queue of Job IDs. New jobs are added on the left, the next job is
// the one on the right.
type Queue struct {
	store *Store
	name  string
}

// Queue gets a queue by its full database key, e.g. "jobs:queued".
func (s *Store) Queue(name string) Queue {
	return Queue{store: s, name: name}
}

// Name is the full database key of the queue.
func (q Queue) Name() string {
	return q.name
}

// Push saves the Job and adds it to the queue, atomically.
//
// The caller must ensure that the Job isn't already on a queue.
func (q Queue) Push(ctx context.Context, job Job) error {
	cmds, err := q.store.saveJob(job)
	if err != nil {
		return err
	}
	return q.store.transaction(ctx, append(cmds, q.lpush(job.ID))...)
}

// PushFront is like Push, but makes the Job the next one in the queue.
func (q Queue) PushFront(ctx context.Context, job Job) error {
	cmds, err := q.store.saveJob(job)
	if err != nil {
		return err
	}
	rpush := q.store.db.B().Rpush().Key(q.name).Element(job.ID).Build()
	return q.store.transaction(ctx, append(cmds, rpush)...)
}

// Move saves the Job and moves it from this queue to the target, atomically.
//
// The caller must own the queue. If the Job is no longer on it, it still gets
// added to the target.
//
// The database doesn't undo the other changes if one of them fails. So if the
// target key holds something other than a list, Move returns an error, but the
// Job is saved and no longer on this queue.
func (q Queue) Move(ctx context.Context, job Job, target Queue) error {
	if q.store != target.store {
		return errors.New("asmodels: cannot move a job to a queue in another store")
	}
	cmds, err := q.store.saveJob(job)
	if err != nil {
		return err
	}
	return q.store.transaction(ctx, append(cmds, q.lrem(job.ID), target.lpush(job.ID))...)
}

// Remove takes a Job ID off the queue, without touching the Job itself. It
// reports whether the ID was on the queue.
func (q Queue) Remove(ctx context.Context, jobID string) (bool, error) {
	removed, err := q.store.db.Do(ctx, q.lrem(jobID)).AsInt64()
	if err != nil {
		return false, q.wrap(err)
	}
	return removed > 0, nil
}

// Peek gets the ID of the next Job, or "" if the queue is empty.
func (q Queue) Peek(ctx context.Context) (string, error) {
	id, err := q.store.db.Do(ctx, q.store.db.B().Lindex().Key(q.name).Index(-1).Build()).ToString()
	if valkey.IsValkeyNil(err) {
		return "", nil
	}
	if err != nil {
		return "", q.wrap(err)
	}
	return id, nil
}

// Len is the number of jobs in the queue.
func (q Queue) Len(ctx context.Context) (int, error) {
	n, err := q.store.db.Do(ctx, q.store.db.B().Llen().Key(q.name).Build()).AsInt64()
	if err != nil {
		return 0, q.wrap(err)
	}
	return int(n), nil
}

// JobIDs gets the IDs of all jobs in the queue, newest first.
func (q Queue) JobIDs(ctx context.Context) ([]string, error) {
	ids, err := q.store.db.Do(ctx, q.store.db.B().Lrange().Key(q.name).Start(0).Stop(-1).Build()).AsStrSlice()
	if err != nil {
		return nil, q.wrap(err)
	}
	return ids, nil
}

func (q Queue) lpush(jobID string) valkey.Completed {
	return q.store.db.B().Lpush().Key(q.name).Element(jobID).Build()
}

func (q Queue) lrem(jobID string) valkey.Completed {
	return q.store.db.B().Lrem().Key(q.name).Count(-1).Element(jobID).Build()
}

func (q Queue) wrap(err error) error {
	return fmt.Errorf("asmodels: queue %s: %w", q.name, err)
}
