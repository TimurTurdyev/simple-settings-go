package integration

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	settings "github.com/TimurTurdyev/simple-settings-go"
	"modernc.org/sqlite"
)

type counter struct {
	driver.Driver
	reads atomic.Int32
}
type connection struct {
	driver.Conn
	reads *atomic.Int32
}

func (c *counter) Open(dsn string) (driver.Conn, error) {
	conn, err := c.Driver.Open(dsn)
	if err != nil {
		return nil, err
	}
	return &connection{conn, &c.reads}, nil
}

func (c *connection) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	c.reads.Add(1)
	return c.Conn.(driver.QueryerContext).QueryContext(ctx, query, args)
}

var counted = &counter{Driver: &sqlite.Driver{}}

func init() { sql.Register("counted-sqlite", counted) }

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
