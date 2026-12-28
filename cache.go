package settings

import (
	"container/list"
	"context"
	"strings"
	"sync"
	"time"
)

// CacheOptions limits the estimated size of retained groups. Zero durations disable expiry.
type CacheOptions struct {
	MaxBytes int64
	TTL      time.Duration
	MaxIdle  time.Duration
}

// Stats counts group lookups. Loads counts read batches, excluding write preconditions.
type Stats struct {
	Hits, Misses, Shared, Loads, Evictions uint64
	Groups                                 int
	Bytes                                  int64
}

type entry struct {
	name              string
	values            group
	cost              int64
	created, accessed time.Time
	recent, age       *list.Element
}

type flight struct {
	done     chan struct{}
	values   group
	cost     int64
	err      error
	canceled bool
}

type cache struct {
	mu          sync.Mutex
	options     CacheOptions
	now         func() time.Time
	entries     map[string]*entry
	pending     map[string]*flight
	recent, age list.List
	stats       Stats
}

func newCache(options CacheOptions) *cache {
	return &cache{
		options: options, now: time.Now,
		entries: make(map[string]*entry),
	}
}

func (c *cache) recordDirectRead(n int) {
	c.mu.Lock()
	c.stats.Misses += uint64(n)
	c.stats.Loads++
	c.mu.Unlock()
}

// Stats expires old entries and returns the counters for this store.
func (s *Store) Stats() Stats {
	c := s.cache
	c.mu.Lock()
	defer c.mu.Unlock()
	c.expire(c.now())
	return c.stats
}

// Invalidate forgets a group, including any load started before invalidation.
func (s *Store) Invalidate(name string) {
	s.cache.invalidate(map[string]bool{groupName(name): true})
}

func (c *cache) invalidate(names map[string]bool) {
	if c.options.MaxBytes == 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for name := range names {
		c.detach(name)
		if e := c.entries[name]; e != nil {
			c.remove(e)
		}
	}
}

// Flush drops all cached groups and detaches pending reads. Counters are cumulative.
func (s *Store) Flush() {
	c := s.cache
	c.mu.Lock()
	defer c.mu.Unlock()
	c.entries = make(map[string]*entry)
	c.pending = nil
	c.age.Init()
	c.recent.Init()
	c.stats.Bytes = 0
	c.stats.Groups = 0
}

func (c *cache) detach(name string) {
	delete(c.pending, name)
	// Release the backing table after a burst of concurrent misses.
	if len(c.pending) == 0 {
		c.pending = nil
	}
}

func (c *cache) remove(e *entry) {
	delete(c.entries, e.name)
	c.recent.Remove(e.recent)
	if e.age != nil {
		c.age.Remove(e.age)
	}
	c.stats.Groups--
	c.stats.Bytes -= e.cost
}

func (c *cache) evict(e *entry) {
	c.remove(e)
	c.stats.Evictions++
}

func (c *cache) expire(now time.Time) {
	for c.options.TTL > 0 && c.age.Len() > 0 {
		e := c.age.Back().Value.(*entry)
		if now.Sub(e.created) < c.options.TTL {
			break
		}
		c.evict(e)
	}
	for c.options.MaxIdle > 0 && c.recent.Len() > 0 {
		e := c.recent.Back().Value.(*entry)
		if now.Sub(e.accessed) < c.options.MaxIdle {
			break
		}
		c.evict(e)
	}
}

func groupCost(name string, values group) int64 {
	// Even a single record allocates a small map with several slots.
	const entryBytes, minMapBytes, recordBytes = 320, 384, 96
	cost := int64(entryBytes + len(name))
	if len(values) > 0 {
		cost += max(minMapBytes, int64(len(values))*recordBytes)
	}
	for k, v := range values {
		cost += int64(len(k) + len(v.raw))
	}
	return cost
}

func (c *cache) keep(name string, f *flight, now time.Time) {
	if f.cost > c.options.MaxBytes {
		return
	}
	for c.stats.Bytes > c.options.MaxBytes-f.cost {
		c.evict(c.recent.Back().Value.(*entry))
	}
	// A short group name may be a slice of a much larger request string.
	name = strings.Clone(name)
	e := &entry{name: name, values: f.values, cost: f.cost, created: now, accessed: now}
	e.recent = c.recent.PushFront(e)
	if c.options.TTL > 0 {
		e.age = c.age.PushFront(e)
	}
	c.entries[name] = e
	c.stats.Groups++
	c.stats.Bytes += e.cost
}

type readFunc func(context.Context, []string) (groups, error)

func (c *cache) load(ctx context.Context, names []string, read readFunc) (groups, error) {
	result := make(groups, len(names))
	for len(names) > 0 {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		own, waiting := c.claim(names, result)
		if len(own) > 0 {
			batch, err := read(ctx, own)
			c.complete(own, waiting, batch, err, ctx.Err() != nil)
			if err != nil {
				return nil, err
			}
		}
		names = nil
		for name, f := range waiting {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-f.done:
				if f.err != nil {
					// A canceled leader must not cancel other callers.
					if f.canceled {
						names = append(names, name)
						continue
					}
					return nil, f.err
				}
				result[name] = f.values
			}
		}
	}
	return result, nil
}

func (c *cache) claim(names []string, result groups) ([]string, map[string]*flight) {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.now()
	c.expire(now)
	var own []string
	var waiting map[string]*flight
	for _, name := range names {
		if e := c.entries[name]; e != nil {
			c.stats.Hits++
			e.accessed = now
			c.recent.MoveToFront(e.recent)
			result[name] = e.values
			continue
		}
		c.stats.Misses++
		if waiting == nil {
			waiting = make(map[string]*flight)
		}
		if f := c.pending[name]; f != nil {
			c.stats.Shared++
			waiting[name] = f
			continue
		}
		f := &flight{done: make(chan struct{})}
		if c.pending == nil {
			c.pending = make(map[string]*flight)
		}
		c.pending[name] = f
		waiting[name] = f
		own = append(own, name)
	}
	if len(own) > 0 {
		c.stats.Loads++
	}
	return own, waiting
}

func (c *cache) complete(own []string, waiting map[string]*flight, batch groups, err error, canceled bool) {
	// Only the loader touches these fields until it closes done.
	for _, name := range own {
		f := waiting[name]
		f.values, f.err, f.canceled = batch[name], err, canceled
		if err == nil {
			f.cost = groupCost(name, f.values)
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.now()
	c.expire(now)
	for _, name := range own {
		f := waiting[name]
		// A writer may have detached this read and started a new one for the same group.
		if c.pending[name] == f {
			c.detach(name)
			if err == nil {
				c.keep(name, f, now)
			}
		}
		close(f.done)
	}
}
