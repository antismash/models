package asmodels

import (
	"context"
	"errors"
	"fmt"
	"maps"

	"github.com/valkey-io/valkey-go"
)

var (
	// ErrNotFound is returned when loading an object that isn't in the database.
	ErrNotFound = errors.New("not found")

	// ErrInvalid is returned when loading an object with invalid values.
	ErrInvalid = errors.New("invalid data")

	// ErrNotQueued is returned when moving a Job that isn't on the queue any more.
	ErrNotQueued = errors.New("not on the queue")
)

// Store loads and saves the objects in a Redis or Valkey database. It is safe
// for concurrent use. Clusters are not supported.
//
// Give the context a deadline: while the database can't be reached, valkey-go
// retries reading until the context is done. Writing is never retried.
type Store struct {
	db valkey.Client
}

// NewStore creates a Store on an open database connection. Closing the
// connection is up to the caller.
func NewStore(db valkey.Client) *Store {
	return &Store{db: db}
}

// LoadJob gets a Job from the database.
func (s *Store) LoadJob(ctx context.Context, id string) (Job, error) {
	job := Job{ID: id}
	err := s.load(ctx, job.Key(), &job)
	return job, err
}

// SaveJob stores the Job, replacing the stored values of all fields it knows.
func (s *Store) SaveJob(ctx context.Context, job Job) error {
	cmds, err := s.saveJob(job)
	if err != nil {
		return err
	}
	return s.transaction(ctx, cmds...)
}

// LoadNotice gets a Notice from the database.
func (s *Store) LoadNotice(ctx context.Context, id string) (Notice, error) {
	notice := Notice{ID: id}
	err := s.load(ctx, notice.Key(), &notice)
	return notice, err
}

// SaveNotice stores the Notice until its ShowUntil time. If that has passed,
// the Notice is deleted.
func (s *Store) SaveNotice(ctx context.Context, notice Notice) error {
	hash, err := notice.MarshalHash()
	if err != nil {
		return err
	}
	return s.transaction(ctx,
		s.hset(notice.Key(), hash),
		s.db.B().Expireat().Key(notice.Key()).Timestamp(notice.ShowUntil.Unix()).Build(),
	)
}

// DeleteNotice removes a Notice. It returns ErrNotFound if there is none.
func (s *Store) DeleteNotice(ctx context.Context, id string) error {
	key := Notice{ID: id}.Key()
	deleted, err := s.db.Do(ctx, s.db.B().Del().Key(key).Build()).AsInt64()
	if err != nil {
		return fmt.Errorf("asmodels: %w", err)
	}
	if deleted == 0 {
		return fmt.Errorf("asmodels: %s: %w", key, ErrNotFound)
	}
	return nil
}

// LoadControl gets a Control from the database.
func (s *Store) LoadControl(ctx context.Context, name string) (Control, error) {
	control := Control{Name: name}
	if err := s.load(ctx, control.Key(), &control); err != nil {
		return control, err
	}
	// Saving a Control under another name would overwrite that worker's one.
	if control.Name != name {
		return Control{Name: name}, fmt.Errorf("asmodels: control:%s: %w: stored name is %q",
			name, ErrInvalid, control.Name)
	}
	return control, nil
}

// SaveControl stores the Control for the next ControlTimeout.
func (s *Store) SaveControl(ctx context.Context, control Control) error {
	hash, err := control.MarshalHash()
	if err != nil {
		return err
	}
	return s.transaction(ctx, s.hset(control.Key(), hash), s.expireControl(control.Key()))
}

// KeepControlAlive restarts the ControlTimeout of a stored Control without
// changing it. It returns ErrNotFound if the Control has already expired.
func (s *Store) KeepControlAlive(ctx context.Context, name string) error {
	key := Control{Name: name}.Key()
	found, err := s.db.Do(ctx, s.expireControl(key)).AsBool()
	if err != nil {
		return fmt.Errorf("asmodels: %w", err)
	}
	if !found {
		return fmt.Errorf("asmodels: %s: %w", key, ErrNotFound)
	}
	return nil
}

func (s *Store) load(ctx context.Context, key string, object interface {
	UnmarshalHash(map[string]string) error
}) error {
	hash, err := s.db.Do(ctx, s.db.B().Hgetall().Key(key).Build()).AsStrMap()
	if err != nil {
		return fmt.Errorf("asmodels: %s: %w", key, err)
	}
	if len(hash) == 0 {
		return fmt.Errorf("asmodels: %s: %w", key, ErrNotFound)
	}
	if err := object.UnmarshalHash(hash); err != nil {
		return fmt.Errorf("asmodels: %s: %w: %w", key, ErrInvalid, err)
	}
	return nil
}

// saveJob returns the commands that store a Job, to run in a transaction.
func (s *Store) saveJob(job Job) ([]valkey.Completed, error) {
	hash, unset, err := job.encode()
	if err != nil {
		return nil, err
	}
	cmds := []valkey.Completed{s.hset(job.Key(), hash)}
	if len(unset) > 0 {
		cmds = append(cmds, s.db.B().Hdel().Key(job.Key()).Field(unset...).Build())
	}
	return cmds, nil
}

func (s *Store) hset(key string, hash map[string]string) valkey.Completed {
	return s.db.B().Hset().Key(key).FieldValue().FieldValueIter(maps.All(hash)).Build()
}

func (s *Store) expireControl(key string) valkey.Completed {
	return s.db.B().Expire().Key(key).Seconds(int64(ControlTimeout.Seconds())).Build()
}

// transaction runs all commands without other clients seeing a state in between.
func (s *Store) transaction(ctx context.Context, cmds ...valkey.Completed) error {
	block := []valkey.Completed{s.db.B().Multi().Build()}
	block = append(block, cmds...)
	block = append(block, s.db.B().Exec().Build())

	// valkey-go sends the commands of one DoMulti call together, so no other
	// commands of this client end up inside the transaction.
	results := s.db.DoMulti(ctx, block...)
	for _, result := range results {
		if err := result.Error(); err != nil {
			return fmt.Errorf("asmodels: %w", err)
		}
	}
	// Errors from running the commands are only in the reply to EXEC.
	replies, err := results[len(results)-1].ToArray()
	if err != nil {
		return fmt.Errorf("asmodels: %w", err)
	}
	for _, reply := range replies {
		if err := reply.Error(); err != nil {
			return fmt.Errorf("asmodels: %w", err)
		}
	}
	return nil
}
