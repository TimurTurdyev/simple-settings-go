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

// LoadMany updates destinations only after every requested key succeeds.
func (s *Store) LoadMany(ctx context.Context, targets ...Target) error {
	if err := ctx.Err(); err != nil || len(targets) == 0 {
		return err
	}
	var names []string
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
	data, err := s.load(ctx, targets, names)
	if err != nil {
		return err
	}
	assignments := make([]func(), 0, len(targets))
	for _, t := range targets {
		assign, err := t.stage(data[t.id.group][t.id.name])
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

func (s *Store) load(ctx context.Context, targets []Target, names []string) (groups, error) {
	if s.cache.options.MaxBytes > 0 {
		return s.cache.load(ctx, names, s.readGroups)
	}
	// An earlier in-flight query can predate a commit by a different store.
	keys := make([]id, 0, len(targets))
	seen := make(map[id]bool)
	for _, t := range targets {
		if !seen[t.id] {
			keys = append(keys, t.id)
			seen[t.id] = true
		}
	}
	s.cache.recordDirectRead(len(names))
	return s.readKeys(ctx, keys)
}

type write struct {
	id
	version int64
	raw     string
}

type batch struct {
	writes       []write
	groups       map[string]bool
	replacements []Change
}

// Apply commits all changes together. Each successful Set or Reset increments the key's version.
func (s *Store) Apply(ctx context.Context, changes ...Change) error {
	if err := ctx.Err(); err != nil || len(changes) == 0 {
		return err
	}
	b, err := prepareBatch(changes)
	if err != nil {
		return err
	}
	err = s.checkReplacements(ctx, b.replacements)
	if err == nil {
		err = s.commit(ctx, b)
	}
	if errors.Is(err, ErrConflict) {
		s.cache.invalidate(b.groups)
	}
	return err
}

func prepareBatch(changes []Change) (batch, error) {
	b := batch{writes: make([]write, 0, len(changes)), groups: make(map[string]bool)}
	seen := make(map[id]bool)
	for _, c := range changes {
		if err := c.id.check(); err != nil {
			return batch{}, err
		}
		if seen[c.id] {
			return batch{}, c.id.wrap(errors.New("duplicate change"))
		}
		if c.version < 0 || c.version == math.MaxInt64 {
			return batch{}, c.id.wrap(errors.New("invalid version"))
		}
		seen[c.id] = true
		raw, err := c.prepare()
		if err != nil {
			return batch{}, c.id.wrap(err)
		}
		b.writes = append(b.writes, write{c.id, c.version, raw})
		b.groups[c.id.group] = true
		if c.version > 0 && c.compatible != nil {
			b.replacements = append(b.replacements, c)
		}
	}
	// Overlapping transactions must lock rows in the same order.
	slices.SortFunc(b.writes, func(a, b write) int {
		if a.group != b.group {
			return strings.Compare(a.group, b.group)
		}
		return strings.Compare(a.name, b.name)
	})
	return b, nil
}

// Check the stored shape even if the caller supplied a version without calling Load.
func (s *Store) checkReplacements(ctx context.Context, changes []Change) error {
	if len(changes) == 0 {
		return nil
	}
	keys := make([]id, len(changes))
	for i, c := range changes {
		keys[i] = c.id
	}
	data, err := s.readKeys(ctx, keys)
	if err != nil {
		return err
	}
	for _, c := range changes {
		r := data[c.id.group][c.id.name]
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

func (s *Store) commit(ctx context.Context, b batch) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("settings: begin: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	for _, w := range b.writes {
		if err := s.write(ctx, tx, w); err != nil {
			return w.wrap(err)
		}
	}
	err = tx.Commit()
	// A lost commit response leaves the outcome unknown.
	s.cache.invalidate(b.groups)
	if err != nil {
		return fmt.Errorf("settings: commit: %w", err)
	}
	return nil
}
