package asmodels

import (
	"context"
	"fmt"
	"slices"
	"strings"
)

// NoticeIDs gets the IDs of all stored notices, sorted.
func (s *Store) NoticeIDs(ctx context.Context) ([]string, error) {
	return s.names(ctx, "notice:", "hash")
}

// ControlNames gets the names of all stored controls, sorted.
func (s *Store) ControlNames(ctx context.Context) ([]string, error) {
	return s.names(ctx, "control:", "hash")
}

// QueueNames gets the full names of all queues starting with the prefix that
// have jobs on them, sorted. The database doesn't keep empty queues.
func (s *Store) QueueNames(ctx context.Context, prefix string) ([]string, error) {
	// Not every key starting with jobs: is a queue, the job statistics aren't.
	return s.keys(ctx, prefix, "list")
}

// names gets the part after the prefix of all matching keys.
func (s *Store) names(ctx context.Context, prefix, keyType string) ([]string, error) {
	names, err := s.keys(ctx, prefix, keyType)
	for i, key := range names {
		names[i] = strings.TrimPrefix(key, prefix)
	}
	return names, err
}

// keys uses SCAN instead of KEYS, which would block the database for everyone.
func (s *Store) keys(ctx context.Context, prefix, keyType string) ([]string, error) {
	var keys []string
	var cursor uint64
	for {
		cmd := s.db.B().Scan().Cursor(cursor).Match(prefix + "*").Count(1000).Type(keyType).Build()
		page, err := s.db.Do(ctx, cmd).AsScanEntry()
		if err != nil {
			return nil, fmt.Errorf("asmodels: list %s*: %w", prefix, err)
		}
		keys = append(keys, page.Elements...)
		cursor = page.Cursor
		if cursor == 0 {
			break
		}
	}
	// SCAN can return a key more than once.
	slices.Sort(keys)
	return slices.Compact(keys), nil
}
