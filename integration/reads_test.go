package integration

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	settings "github.com/TimurTurdyev/simple-settings-go"
	"modernc.org/sqlite"
)

type counter struct {
	driver.Driver
	reads atomic.Int32
	rows  atomic.Int32
	pause atomic.Pointer[barrier]
}

type barrier struct{ ready, release chan struct{} }

type connection struct {
	driver.Conn
	stats *counter
}

type countedRows struct {
	driver.Rows
	stats *counter
}

func (r countedRows) Next(values []driver.Value) error {
	if err := r.Rows.Next(values); err != nil {
		return err
	}
	r.stats.rows.Add(1)
	if pause := r.stats.pause.Swap(nil); pause != nil {
		close(pause.ready)
		<-pause.release
	}
	return nil
}

func (c *counter) Open(dsn string) (driver.Conn, error) {
	conn, err := c.Driver.Open(dsn)
	if err != nil {
		return nil, err
	}
	return &connection{conn, c}, nil
}

func (c *connection) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	c.stats.reads.Add(1)
	rows, err := c.Conn.(driver.QueryerContext).QueryContext(ctx, query, args)
	if err != nil {
		return nil, err
	}
	return countedRows{rows, c.stats}, nil
}

var counted = &counter{Driver: &sqlite.Driver{}}

func init() { sql.Register("counted-sqlite", counted) }

func TestUncachedReadAfterCommit(t *testing.T) {
	dsn := "file:" + filepath.Join(t.TempDir(), "reads.db") + "?_pragma=journal_mode(WAL)&_pragma=busy_timeout(3000)"
	reader := open(t, "counted-sqlite", dsn, settings.SQLite)
	writer := open(t, "sqlite", dsn, settings.SQLite)
	k := settings.Key[bool]{Name: "open"}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := writer.Apply(ctx, k.Set(0, true)); err != nil {
		t.Fatal(err)
	}

	pause := &barrier{make(chan struct{}), make(chan struct{})}
	counted.pause.Store(pause)
	defer counted.pause.Store(nil)
	first := make(chan error, 1)
	go func() {
		v, err := k.Load(ctx, reader)
		if err == nil && (!v.Value || v.Version != 1) {
			err = fmt.Errorf("first read: %+v", v)
		}
		first <- err
	}()
	defer func() {
		close(pause.release)
		if err := <-first; err != nil {
			t.Error(err)
		}
	}()
	select {
	case <-pause.ready:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err := writer.Apply(ctx, k.Set(1, false)); err != nil {
		t.Fatal(err)
	}
	second, err := k.Load(ctx, reader)
	if err != nil || second.Version != 2 || second.Value || reader.Stats().Shared != 0 {
		t.Fatal(second, err, reader.Stats())
	}
}

func TestSelectedRows(t *testing.T) {
	ctx := t.Context()
	s := open(t, "counted-sqlite", ":memory:", settings.SQLite)
	ax := settings.Key[int]{Group: "a", Name: "x"}
	ay := settings.Key[int]{Group: "a", Name: "y"}
	bx := settings.Key[int]{Group: "b", Name: "x"}
	by := settings.Key[int]{Group: "b", Name: "y"}
	if err := s.Apply(ctx, ax.Set(0, 1), ay.Set(0, 2), bx.Set(0, 3), by.Set(0, 4)); err != nil {
		t.Fatal(err)
	}
	var x, y, again settings.Snapshot[int]
	counted.reads.Store(0)
	counted.rows.Store(0)
	if err := s.LoadMany(ctx, ax.Into(&x), by.Into(&y), ax.Into(&again)); err != nil {
		t.Fatal(err)
	}
	if x.Value != 1 || y.Value != 4 || again != x || counted.reads.Load() != 1 || counted.rows.Load() != 2 {
		t.Errorf("selected %v %v %v, queries=%d rows=%d", x, y, again, counted.reads.Load(), counted.rows.Load())
	}
	counted.reads.Store(0)
	counted.rows.Store(0)
	fresh := settings.Key[int]{Group: "b", Name: "new"}
	if err := s.Apply(ctx, ax.Set(1, 5), ay.Reset(1), fresh.Set(0, 6)); err != nil {
		t.Fatal(err)
	}
	if counted.reads.Load() != 1 || counted.rows.Load() != 1 {
		t.Errorf("preflight queries=%d rows=%d", counted.reads.Load(), counted.rows.Load())
	}
}

func TestReadCount(t *testing.T) {
	ctx := context.Background()
	for _, cache := range []bool{false, true} {
		var opts []settings.Option
		if cache {
			opts = append(opts, settings.WithCache(settings.CacheOptions{MaxBytes: 1 << 20, TTL: time.Minute}))
		}
		s := open(t, "counted-sqlite", ":memory:", settings.SQLite, opts...)
		var keys [10]settings.Key[int]
		var values [10]settings.Snapshot[int]
		var writes []settings.Change
		var targets []settings.Target
		for i := range keys {
			keys[i] = settings.Key[int]{Name: fmt.Sprintf("key%d", i), Group: "shop"}
			writes = append(writes, keys[i].Set(0, i))
			targets = append(targets, keys[i].Into(&values[i]))
		}
		if err := s.Apply(ctx, writes...); err != nil {
			t.Fatal(err)
		}
		counted.reads.Store(0)
		if err := s.LoadMany(ctx, targets...); err != nil {
			t.Fatal(err)
		}
		if n := counted.reads.Load(); n != 1 {
			t.Fatalf("cold batch: %d queries", n)
		}
		for i, v := range values {
			if v.Value != i || v.Version != 1 || !v.Set {
				t.Fatal(i, v)
			}
			if _, err := keys[i].Load(ctx, s); err != nil {
				t.Fatal(err)
			}
		}
		want := int32(11)
		if cache {
			want = 1
		}
		if n := counted.reads.Load(); n != want {
			t.Fatalf("cache=%v queries=%d, want %d", cache, n, want)
		}
		t.Logf("cache=%v, cold batch=1, ten subsequent lookups=%d", cache, want-1)
		flag := settings.Key[bool]{Name: "enabled", Group: "chat"}
		label := settings.Key[string]{Name: "title", Group: "mail"}
		var enabled settings.Snapshot[bool]
		var title settings.Snapshot[string]
		if err := s.LoadMany(ctx, keys[0].Into(&values[0]), flag.Into(&enabled), label.Into(&title)); err != nil {
			t.Fatal(err)
		}
		if counted.reads.Load() != want+1 {
			t.Fatal("mixed groups should add one query")
		}
		if err := s.Apply(ctx, keys[1].Set(1, 90)); err != nil {
			t.Fatal(err)
		}
		updated, err := keys[1].Load(ctx, s)
		if err != nil || updated.Value != 90 || updated.Version != 2 {
			t.Fatal(updated, err)
		}
	}
}
