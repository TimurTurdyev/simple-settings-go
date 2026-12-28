package settings

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
)

// ErrConflict means another writer changed at least one key in the batch.
var ErrConflict = errors.New("settings: version conflict")

// Store shares a database pool and local cache across goroutines.
type Store struct {
	db      *sql.DB
	dialect Dialect
	cache   *cache
}

// Option configures a Store at construction.
type Option struct{ cache CacheOptions }

// WithCache enables group caching within one Store and requires MaxBytes > 0.
func WithCache(options CacheOptions) Option { return Option{options} }

// New uses an existing pool. The caller owns the pool and creates the table separately.
func New(db *sql.DB, dialect Dialect, options ...Option) (*Store, error) {
	if db == nil {
		return nil, errors.New("settings: missing database")
	}
	if dialect != SQLite && dialect != Postgres && dialect != MySQL {
		return nil, fmt.Errorf("settings: unknown dialect %q", dialect)
	}
	var config CacheOptions
	if len(options) > 1 {
		return nil, errors.New("settings: duplicate cache options")
	}
	if len(options) == 1 {
		config = options[0].cache
		if config.MaxBytes <= 0 || config.TTL < 0 || config.MaxIdle < 0 {
			return nil, errors.New("settings: cache requires a positive byte budget and non-negative durations")
		}
	}
	return &Store{db: db, dialect: dialect, cache: newCache(config)}, nil
}

// LoadMany reads missing groups together. It updates destinations only if every key succeeds.
func (s *Store) LoadMany(ctx context.Context, targets ...Target) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	names := make([]string, 0, len(targets))
	seen := make(map[string]bool)
	for _, t := range targets {
		if err := t.id.check(); err != nil {
			return err
		}
		if !seen[t.id.group] {
			names = append(names, t.id.group)
			seen[t.id.group] = true
		}
	}
	groups, err := s.cache.load(ctx, names, s.readGroups)
	if err != nil {
		return err
	}
	assignments := make([]func(), 0, len(targets))
	for _, t := range targets {
		assign, err := t.stage(groups[t.id.group][t.id.name])
		if err != nil {
			return t.id.wrap(err)
		}
		assignments = append(assignments, assign)
	}
	for _, assign := range assignments {
		assign()
	}
	return nil
}

type write struct {
	id
	version int64
	raw     string
}

// Apply commits all changes together. Each successful Set or Reset increments the key's version.
func (s *Store) Apply(ctx context.Context, changes ...Change) (err error) {
	if err := ctx.Err(); err != nil || len(changes) == 0 {
		return err
	}
	writes := make([]write, 0, len(changes))
	seen := make(map[id]bool)
	groups := make(map[string]bool)
	for _, change := range changes {
		key := change.id
		if err := key.check(); err != nil {
			return err
		}
		if seen[key] {
			return key.wrap(errors.New("duplicate change"))
		}
		if change.version < 0 || change.version == math.MaxInt64 {
			return key.wrap(errors.New("invalid version"))
		}
		seen[key] = true
		raw, err := change.prepare()
		if err != nil {
			return key.wrap(err)
		}
		writes = append(writes, write{key, change.version, raw})
		groups[key.group] = true
	}

	committing := false
	defer func() {
		// A conflict reveals a stale group. A lost commit response leaves the outcome unknown.
		if committing || errors.Is(err, ErrConflict) {
			s.cache.invalidate(groups)
		}
	}()
	if err := s.checkReplacements(ctx, changes); err != nil {
		return err
	}
	// Acquire row locks in the same order for overlapping batches.
	slices.SortFunc(writes, func(a, b write) int {
		if a.group != b.group {
			return strings.Compare(a.group, b.group)
		}
		return strings.Compare(a.name, b.name)
	})
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("settings: begin: %w", err)
	}
	defer tx.Rollback()
	for _, w := range writes {
		if err := s.write(ctx, tx, w); err != nil {
			return w.id.wrap(err)
		}
	}
	committing = true
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("settings: commit: %w", err)
	}
	return nil
}

// Check the stored shape even when the caller supplied a version without calling Load.
func (s *Store) checkReplacements(ctx context.Context, changes []Change) error {
	var names []string
	seen := make(map[string]bool)
	for _, c := range changes {
		if c.version > 0 && c.compatible != nil && !seen[c.id.group] {
			names = append(names, c.id.group)
			seen[c.id.group] = true
		}
	}
	if len(names) == 0 {
		return nil
	}
	groups, err := s.readGroups(ctx, names)
	if err != nil {
		return err
	}
	for _, c := range changes {
		if c.version == 0 || c.compatible == nil {
			continue
		}
		r := groups[c.id.group][c.id.name]
		if r.version != c.version {
			return c.id.wrap(ErrConflict)
		}
		if r.raw != "" {
			if err := c.compatible(r.raw); err != nil {
				return c.id.wrap(err)
			}
		}
	}
	return nil
}
