package integration

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	settings "github.com/TimurTurdyev/simple-settings-go"
	_ "github.com/go-sql-driver/mysql"
	_ "github.com/jackc/pgx/v5/stdlib"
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

func open(t *testing.T, driver, dsn string, dialect settings.Dialect, opts ...settings.Option) *settings.Store {
	t.Helper()
	db, err := sql.Open(driver, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	s, err := settings.New(db, dialect, opts...)
	if err != nil {
		t.Fatal(err)
	}
	if err = s.CreateTable(context.Background()); err != nil {
		t.Fatal(err)
	}
	return s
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

func TestStore(t *testing.T) {
	ctx := context.Background()
	driver, dsn, dialect := "sqlite", "file:"+filepath.Join(t.TempDir(), "app.db")+"?_pragma=busy_timeout(5000)", settings.SQLite
	if pg := os.Getenv("SETTINGS_TEST_POSTGRES"); pg != "" {
		driver, dsn, dialect = "pgx", pg, settings.Postgres
	}
	if mysql := os.Getenv("SETTINGS_TEST_MYSQL"); mysql != "" {
		driver, dsn, dialect = "mysql", mysql, settings.MySQL
	}
	t.Log(dialect)
	s := open(t, driver, dsn, dialect, settings.WithCache(settings.CacheOptions{MaxBytes: 1 << 20}))
	other := open(t, driver, dsn, dialect)
	prefix := fmt.Sprintf("test-%d", time.Now().UnixNano())
	t.Run("null, false, reset and stale versions", func(t *testing.T) {
		key := settings.Key[*bool]{Group: prefix, Name: "enabled", Default: func() *bool { v := true; return &v }}
		check := func(version int64, set bool, expected *bool) {
			t.Helper()
			snap, err := key.Load(ctx, s)
			if err != nil || snap.Version != version || snap.Set != set || (snap.Value == nil) != (expected == nil) ||
				expected != nil && *snap.Value != *expected {
				t.Fatal(snap, err)
			}
		}
		yes, no := true, false
		check(0, false, &yes)
		if err := s.Apply(ctx, key.Set(0, nil)); err != nil {
			t.Fatal(err)
		}
		check(1, true, nil)
		strict := settings.Key[bool]{Group: prefix, Name: "enabled"}
		if _, err := strict.Load(ctx, s); err == nil {
			t.Fatal("null was decoded as false")
		}
		if err := s.Apply(ctx, key.Set(1, &no)); err != nil {
			t.Fatal(err)
		}
		check(2, true, &no)
		if err := s.Apply(ctx, key.Reset(2)); err != nil {
			t.Fatal(err)
		}
		check(3, false, &yes)
		if err := s.Apply(ctx, key.Set(0, &no)); !errors.Is(err, settings.ErrConflict) {
			t.Fatal(err)
		}
		check(3, false, &yes)
	})

	t.Run("reload a stale form after another store writes", func(t *testing.T) {
		key := settings.Key[string]{Group: prefix, Name: "subject"}
		for i, value := range []string{"one", "two", "three"} {
			original, err := key.Load(ctx, s)
			if err != nil || original.Version != int64(i) {
				t.Fatal(original, err)
			}
			if err := other.Apply(ctx, key.Set(original.Version, value)); err != nil {
				t.Fatal(err)
			}
			change := key.Set(original.Version, "stale")
			if i == 2 {
				change = key.Reset(original.Version)
			}
			err = s.Apply(ctx, change)
			var failed *settings.KeyError
			if !errors.Is(err, settings.ErrConflict) || !errors.As(err, &failed) || failed.Group != prefix || failed.Name != key.Name {
				t.Fatal(err)
			}
			next, err := key.Load(ctx, s)
			if err != nil || next.Value != value || next.Version != original.Version+1 {
				t.Fatal("stale after conflict", next, err)
			}
		}
	})

	t.Run("atomic rollback, duplicate and validation", func(t *testing.T) {
		a := settings.Key[int]{Group: prefix, Name: "a", Validate: func(i int) error {
			if i < 0 {
				return fmt.Errorf("negative")
			}
			return nil
		}}
		z := settings.Key[int]{Group: prefix, Name: "z"}
		if err := s.Apply(ctx, a.Set(0, 1), z.Set(0, 2)); err != nil {
			t.Fatal(err)
		}
		if err := s.Apply(ctx, a.Set(1, 10), z.Reset(5)); !errors.Is(err, settings.ErrConflict) {
			t.Fatal(err)
		}
		if err := s.Apply(ctx, a.Set(1, 3), a.Reset(1)); err == nil {
			t.Fatal("duplicate key accepted")
		}
		if err := s.Apply(ctx, a.Set(1, -1), z.Reset(1)); err == nil {
			t.Fatal("invalid value accepted")
		}
		var av, zv settings.Snapshot[int]
		if err := other.LoadMany(ctx, a.Into(&av), z.Into(&zv)); err != nil {
			t.Fatal(err)
		}
		if av.Value != 1 || av.Version != 1 || zv.Value != 2 || zv.Version != 1 {
			t.Fatal(av, zv)
		}
		wrong := settings.Key[string]{Group: prefix, Name: "z"}
		var dst settings.Snapshot[string]
		av.Value = 100
		if err := s.LoadMany(ctx, a.Into(&av), wrong.Into(&dst)); err == nil || av.Value != 100 {
			t.Fatal("partial result", av, err)
		}
	})

	t.Run("independent groups, case and versioned structures", func(t *testing.T) {
		type old struct{ Text string }
		type current struct {
			Text string
			Tags []string
		}
		v1 := settings.Key[old]{Group: prefix, Name: "welcome"}
		v2 := settings.Key[current]{Group: prefix, Name: "welcome"}
		special := settings.Key[string]{Group: prefix, Name: "Welcome"}
		if err := s.Apply(ctx, v1.Set(0, old{"Hi"}), special.Set(0, "ok")); err != nil {
			t.Fatal(err)
		}
		a, err := v2.Load(ctx, s)
		if err != nil || a.Value.Text != "Hi" || a.Value.Tags != nil {
			t.Fatal(a, err)
		}
		if err = s.Apply(ctx, v2.Set(a.Version, current{"Hi", []string{"new"}})); err != nil {
			t.Fatal(err)
		}
		if err = s.Apply(ctx, v1.Set(2, old{"lost"})); err == nil {
			t.Fatal("overwrote unknown fields")
		}
		legacy, err := v1.Load(ctx, s)
		if err != nil || legacy.Value.Text != "Hi" || legacy.Version != 2 {
			t.Fatal("old reader cannot read known fields", legacy, err)
		}
		b, err := v2.Load(ctx, s)
		if err != nil {
			t.Fatal(err)
		}
		b.Value.Tags[0] = "changed"
		again, err := v2.Load(ctx, s)
		if err != nil || again.Value.Tags[0] != "new" {
			t.Fatal(again, err)
		}
		title, err := special.Load(ctx, s)
		if err != nil || title.Value != "ok" {
			t.Fatal(title, err)
		}
	})

	t.Run("protect case sensitive fields and fixed arrays", func(t *testing.T) {
		type legacy struct {
			ID int `json:"id"`
		}
		type expanded struct {
			ID    int `json:"id"`
			Extra int `json:"ID"`
		}
		full := settings.Key[expanded]{Group: prefix, Name: "identifiers"}
		old := settings.Key[legacy]{Group: prefix, Name: full.Name}
		long := settings.Key[[2]int]{Group: prefix, Name: "pair"}
		short := settings.Key[[1]int]{Group: prefix, Name: long.Name}
		if err := s.Apply(ctx, full.Set(0, expanded{1, 2}), long.Set(0, [2]int{1, 2})); err != nil {
			t.Fatal(err)
		}
		if v, err := old.Load(ctx, s); err != nil || v.Value.ID != 1 {
			t.Error(v, err)
		}
		if err := s.Apply(ctx, old.Set(1, legacy{3})); err == nil {
			t.Error("discarded case-sensitive extra field")
		}
		if err := s.Apply(ctx, short.Set(1, [1]int{3})); err == nil {
			t.Error("truncated stored array")
		}
	})

	t.Run("validate serialized value", func(t *testing.T) {
		type delivery struct {
			Zones []string `json:"zones,omitempty"`
		}
		key := settings.Key[delivery]{Group: prefix, Name: "delivery", Validate: func(v delivery) error {
			if v.Zones == nil {
				return errors.New("missing zones")
			}
			return nil
		}}
		if err := s.Apply(ctx, key.Set(0, delivery{[]string{}})); err == nil {
			t.Error("accepted a value that fails validation on read")
		}
	})

	t.Run("competing insert and reversed updates", func(t *testing.T) {
		a := settings.Key[int]{Group: prefix, Name: "first"}
		b := settings.Key[int]{Group: prefix, Name: "second"}
		for _, v := range []int64{0, 1} {
			start := make(chan struct{})
			done := make(chan error, 2)
			go func() { <-start; done <- s.Apply(ctx, a.Set(v, 1), b.Set(v, 1)) }()
			go func() { <-start; done <- other.Apply(ctx, b.Set(v, 2), a.Set(v, 2)) }()
			close(start)
			e1, e2 := <-done, <-done
			if !((e1 == nil && errors.Is(e2, settings.ErrConflict)) || (e2 == nil && errors.Is(e1, settings.ErrConflict))) {
				t.Fatal(e1, e2)
			}
			var x, y settings.Snapshot[int]
			if err := other.LoadMany(ctx, a.Into(&x), b.Into(&y)); err != nil || x != y || x.Version != v+1 {
				t.Fatal(x, y, err)
			}
		}
	})
}
