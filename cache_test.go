package settings

import (
	"context"
	"errors"
	"reflect"
	"sync/atomic"
	"testing"
	"time"
)

func TestBudgetAndExpiration(t *testing.T) {
	now := time.Unix(100, 0)
	cost := groupCost("a", group{"n": {raw: "1"}})
	c := newCache(CacheOptions{MaxBytes: 2 * cost, TTL: 10 * time.Minute, MaxIdle: 6 * time.Minute})
	c.now = func() time.Time { return now }
	s := Store{cache: c}
	var reads []string
	read := func(_ context.Context, names []string) (groups, error) {
		reads = append(reads, names...)
		result := groups{}
		for _, n := range names {
			result[n] = group{"n": {raw: "1"}}
		}
		return result, nil
	}
	load := func(names ...string) {
		t.Helper()
		if _, err := c.load(context.Background(), names, read); err != nil {
			t.Fatal(err)
		}
	}
	load("a", "b")
	now = now.Add(4 * time.Minute)
	load("a")
	load("c")
	load("a", "c")
	if !reflect.DeepEqual(reads, []string{"a", "b", "c"}) || s.Stats().Bytes != 2*cost {
		t.Fatal(reads, s.Stats())
	}
	now = now.Add(5 * time.Minute)
	load("a")
	now = now.Add(time.Minute)
	if st := s.Stats(); st.Groups != 0 || st.Bytes != 0 || st.Evictions != 3 {
		t.Fatal(st)
	}
	load("b")
	load(string(make([]byte, 2*cost)))
	if st := s.Stats(); st.Groups != 1 || st.Bytes != cost {
		t.Fatal(st)
	}
	load("b")
	if st := s.Stats(); st.Loads != 4 {
		t.Fatal(st)
	}
}

func TestOldReadCannotRefillAfterInvalidation(t *testing.T) {
	for _, flush := range []bool{false, true} {
		s := Store{cache: newCache(CacheOptions{MaxBytes: 4096})}
		var calls atomic.Int32
		started, release := make(chan struct{}), make(chan struct{})
		read := func(context.Context, []string) (groups, error) {
			if calls.Add(1) == 1 {
				close(started)
				<-release
				return groups{"shop": {"title": {raw: "old"}}}, nil
			}
			return groups{"shop": {"title": {raw: "new"}}}, nil
		}
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		load := func() string {
			g, err := s.cache.load(ctx, []string{"shop"}, read)
			if err != nil {
				t.Error(err)
			}
			return g["shop"]["title"].raw
		}
		done := make(chan string, 1)
		go func() { done <- load() }()
		<-started
		if flush {
			s.Flush()
		} else {
			s.Invalidate("shop")
		}
		fresh := load()
		close(release)
		<-done
		if fresh != "new" || load() != "new" || calls.Load() != 2 {
			t.Fatal("stale group or duplicate query")
		}
		cancel()
	}
}

func TestSharedReadCancellationAndOverlap(t *testing.T) {
	s := Store{cache: newCache(CacheOptions{MaxBytes: 4096})}
	ctx, stop := context.WithTimeout(context.Background(), 5*time.Second)
	defer stop()
	leader, cancel := context.WithCancel(ctx)
	defer cancel()
	started := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		_, err := s.cache.load(leader, []string{"a"}, func(ctx context.Context, _ []string) (groups, error) {
			close(started)
			<-ctx.Done()
			return nil, ctx.Err()
		})
		done <- err
	}()
	<-started
	var names []string
	result, err := s.cache.load(ctx, []string{"a", "b"}, func(_ context.Context, missing []string) (groups, error) {
		names = append(names, missing...)
		cancel()
		return groups{missing[0]: {"key": {raw: "ok"}}}, nil
	})
	if err != nil || !errors.Is(<-done, context.Canceled) || !reflect.DeepEqual(names, []string{"b", "a"}) || len(result) != 2 {
		t.Fatal(err, names, result)
	}
	if st := s.Stats(); st.Shared != 1 || st.Loads != 3 {
		t.Fatal(st)
	}
}

func TestConcurrentMissesShareOneRead(t *testing.T) {
	c := newCache(CacheOptions{MaxBytes: 4096})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	const n = 32
	var calls atomic.Int32
	release := make(chan struct{})
	done := make(chan error, n)
	for i := 0; i < n; i++ {
		go func() {
			_, err := c.load(ctx, []string{"shop"}, func(ctx context.Context, _ []string) (groups, error) {
				calls.Add(1)
				select {
				case <-release:
					return groups{"shop": {}}, nil
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			})
			done <- err
		}()
	}
	store := Store{cache: c}
	for store.Stats().Shared != n-1 && ctx.Err() == nil {
		time.Sleep(time.Millisecond)
	}
	close(release)
	for i := 0; i < n; i++ {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
	if calls.Load() != 1 || store.Stats().Shared != n-1 {
		t.Fatal(calls.Load(), store.Stats())
	}
}

func TestCanceledWaiterAndFailedLoad(t *testing.T) {
	s := Store{cache: newCache(CacheOptions{MaxBytes: 4096})}
	ctx, stop := context.WithTimeout(context.Background(), 5*time.Second)
	defer stop()
	waiter, cancel := context.WithCancel(ctx)
	defer cancel()
	started, release := make(chan struct{}), make(chan struct{})
	failed := errors.New("database unavailable")
	done := make(chan error, 1)
	go func() {
		_, err := s.cache.load(ctx, []string{"a"}, func(ctx context.Context, _ []string) (groups, error) {
			close(started)
			select {
			case <-release:
				return nil, failed
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		})
		done <- err
	}()
	<-started
	waitDone := make(chan error, 1)
	go func() {
		_, err := s.cache.load(waiter, []string{"a"}, func(context.Context, []string) (groups, error) {
			return nil, errors.New("unexpected second query")
		})
		waitDone <- err
	}()
	for s.Stats().Shared == 0 && ctx.Err() == nil {
		time.Sleep(time.Millisecond)
	}
	cancel()
	if err := <-waitDone; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	close(release)
	if err := <-done; !errors.Is(err, failed) {
		t.Fatal(err)
	}
	_, err := s.cache.load(ctx, []string{"a"}, func(context.Context, []string) (groups, error) {
		return groups{"a": {}}, nil
	})
	if st := s.Stats(); err != nil || st.Loads != 2 || st.Groups != 1 {
		t.Fatal(st, err)
	}
}
