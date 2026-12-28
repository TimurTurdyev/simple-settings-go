package integration

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	settings "github.com/TimurTurdyev/simple-settings-go"
	_ "github.com/go-sql-driver/mysql"
	_ "github.com/jackc/pgx/v5/stdlib"
	_ "modernc.org/sqlite"
)

func open(t *testing.T, driver, dsn string, dialect settings.Dialect, opts ...settings.Option) *settings.Store {
	t.Helper()
	db, err := sql.Open(driver, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	s, err := settings.New(db, dialect, opts...)
	if err != nil {
		t.Fatal(err)
	}
	if err = s.CreateTable(context.Background()); err != nil {
		t.Fatal(err)
	}
	return s
}

type stores struct {
	cached, direct *settings.Store
	group          string
}

func TestStore(t *testing.T) {
	driver, dsn, dialect := "sqlite", "file:"+filepath.Join(t.TempDir(), "app.db")+"?_pragma=busy_timeout(5000)", settings.SQLite
	if pg := os.Getenv("SETTINGS_TEST_POSTGRES"); pg != "" {
		driver, dsn, dialect = "pgx", pg, settings.Postgres
	}
	if mysql := os.Getenv("SETTINGS_TEST_MYSQL"); mysql != "" {
		driver, dsn, dialect = "mysql", mysql, settings.MySQL
	}
	t.Log(dialect)
	db := stores{
		cached: open(t, driver, dsn, dialect, settings.WithCache(settings.CacheOptions{MaxBytes: 1 << 20})),
		direct: open(t, driver, dsn, dialect),
		group:  fmt.Sprintf("test-%d", time.Now().UnixNano()),
	}
	t.Run("null, false, reset and stale versions", db.reset)
	t.Run("reload a stale form after another store writes", db.staleForm)
	t.Run("atomic rollback, duplicate and validation", db.rollback)
	t.Run("independent groups, case and versioned structures", db.evolution)
	t.Run("protect case sensitive fields and fixed arrays", db.shape)
	t.Run("validate serialized value", db.validation)
	t.Run("competing insert and reversed updates", db.concurrentWrites)
	t.Run("dynamic numbers", db.numbers)
	t.Run("large mixed batches", db.largeRead)
}

func (db stores) largeRead(t *testing.T) {
	ctx := t.Context()
	first := settings.Key[int]{Group: db.group, Name: "batch"}
	last := settings.Key[int]{Group: db.group + "-extra", Name: "batch"}
	if err := db.cached.Apply(ctx, first.Set(0, 7), last.Set(0, 9)); err != nil {
		t.Fatal(err)
	}
	if err := db.cached.Apply(ctx, first.Set(1, 8), last.Set(1, 10)); err != nil {
		t.Fatal(err)
	}
	var left, right settings.Snapshot[int]
	targets := []settings.Target{first.Into(&left)}
	for i := range 498 {
		missing := settings.Key[int]{Group: last.Group, Name: fmt.Sprintf("missing-%d", i)}
		targets = append(targets, missing.Into(new(settings.Snapshot[int])))
	}
	if err := db.direct.LoadMany(ctx, targets...); err != nil || left.Value != 8 {
		t.Fatal(left, err)
	}
	left.Value = 99
	wrong := settings.Key[string]{Group: last.Group, Name: last.Name}
	if err := db.direct.LoadMany(ctx, append(targets, wrong.Into(new(settings.Snapshot[string])))...); err == nil || left.Value != 99 {
		t.Fatal("late failure changed a destination", left, err)
	}
	if err := db.direct.LoadMany(ctx, append(targets, last.Into(&right))...); err != nil || left.Value != 8 || right.Value != 10 {
		t.Fatal(left, right, err)
	}
}

func (db stores) reset(t *testing.T) {
	ctx := t.Context()
	key := settings.Key[*bool]{Group: db.group, Name: "enabled", Default: func() *bool { v := true; return &v }}
	check := func(version int64, set bool, expected *bool) {
		t.Helper()
		snap, err := key.Load(ctx, db.cached)
		if err != nil || snap.Version != version || snap.Set != set || (snap.Value == nil) != (expected == nil) ||
			expected != nil && *snap.Value != *expected {
			t.Fatal(snap, err)
		}
	}
	yes, no := true, false
	check(0, false, &yes)
	if err := db.cached.Apply(ctx, key.Set(0, nil)); err != nil {
		t.Fatal(err)
	}
	check(1, true, nil)
	strict := settings.Key[bool]{Group: db.group, Name: "enabled"}
	if _, err := strict.Load(ctx, db.cached); err == nil {
		t.Fatal("null was decoded as false")
	}
	if err := db.cached.Apply(ctx, key.Set(1, &no)); err != nil {
		t.Fatal(err)
	}
	check(2, true, &no)
	if err := db.cached.Apply(ctx, key.Reset(2)); err != nil {
		t.Fatal(err)
	}
	check(3, false, &yes)
	if err := db.cached.Apply(ctx, key.Set(0, &no)); !errors.Is(err, settings.ErrConflict) {
		t.Fatal(err)
	}
	check(3, false, &yes)
}

func (db stores) staleForm(t *testing.T) {
	ctx := t.Context()
	key := settings.Key[string]{Group: db.group, Name: "subject"}
	for i, value := range []string{"one", "two", "three"} {
		original, err := key.Load(ctx, db.cached)
		if err != nil || original.Version != int64(i) {
			t.Fatal(original, err)
		}
		if err := db.direct.Apply(ctx, key.Set(original.Version, value)); err != nil {
			t.Fatal(err)
		}
		change := key.Set(original.Version, "stale")
		if i == 2 {
			change = key.Reset(original.Version)
		}
		err = db.cached.Apply(ctx, change)
		var failed *settings.KeyError
		if !errors.Is(err, settings.ErrConflict) || !errors.As(err, &failed) || failed.Group != db.group || failed.Name != key.Name {
			t.Fatal(err)
		}
		next, err := key.Load(ctx, db.cached)
		if err != nil || next.Value != value || next.Version != original.Version+1 {
			t.Fatal("stale after conflict", next, err)
		}
	}
}

func (db stores) rollback(t *testing.T) {
	ctx := t.Context()
	a := settings.Key[int]{Group: db.group, Name: "a", Validate: func(i int) error {
		if i < 0 {
			return fmt.Errorf("negative")
		}
		return nil
	}}
	z := settings.Key[int]{Group: db.group, Name: "z"}
	if err := db.cached.Apply(ctx, a.Set(0, 1), z.Set(0, 2)); err != nil {
		t.Fatal(err)
	}
	if err := db.cached.Apply(ctx, a.Set(1, 10), z.Reset(5)); !errors.Is(err, settings.ErrConflict) {
		t.Fatal(err)
	}
	if err := db.cached.Apply(ctx, a.Set(1, 3), a.Reset(1)); err == nil {
		t.Fatal("duplicate key accepted")
	}
	if err := db.cached.Apply(ctx, a.Set(1, -1), z.Reset(1)); err == nil {
		t.Fatal("invalid value accepted")
	}
	var av, zv settings.Snapshot[int]
	if err := db.direct.LoadMany(ctx, a.Into(&av), z.Into(&zv)); err != nil {
		t.Fatal(err)
	}
	if av.Value != 1 || av.Version != 1 || zv.Value != 2 || zv.Version != 1 {
		t.Fatal(av, zv)
	}
	wrong := settings.Key[string]{Group: db.group, Name: "z"}
	var dst settings.Snapshot[string]
	av.Value = 100
	if err := db.cached.LoadMany(ctx, a.Into(&av), wrong.Into(&dst)); err == nil || av.Value != 100 {
		t.Fatal("partial result", av, err)
	}
}

func (db stores) evolution(t *testing.T) {
	ctx := t.Context()
	type old struct{ Text string }
	type current struct {
		Text string
		Tags []string
	}
	v1 := settings.Key[old]{Group: db.group, Name: "welcome"}
	v2 := settings.Key[current]{Group: db.group, Name: "welcome"}
	special := settings.Key[string]{Group: db.group, Name: "Welcome"}
	if err := db.cached.Apply(ctx, v1.Set(0, old{"Hi"}), special.Set(0, "ok")); err != nil {
		t.Fatal(err)
	}
	a, err := v2.Load(ctx, db.cached)
	if err != nil || a.Value.Text != "Hi" || a.Value.Tags != nil {
		t.Fatal(a, err)
	}
	if err = db.cached.Apply(ctx, v2.Set(a.Version, current{"Hi", []string{"new"}})); err != nil {
		t.Fatal(err)
	}
	if err = db.cached.Apply(ctx, v1.Set(2, old{"lost"})); err == nil {
		t.Fatal("overwrote unknown fields")
	}
	legacy, err := v1.Load(ctx, db.cached)
	if err != nil || legacy.Value.Text != "Hi" || legacy.Version != 2 {
		t.Fatal("old reader cannot read known fields", legacy, err)
	}
	b, err := v2.Load(ctx, db.cached)
	if err != nil {
		t.Fatal(err)
	}
	b.Value.Tags[0] = "changed"
	again, err := v2.Load(ctx, db.cached)
	if err != nil || again.Value.Tags[0] != "new" {
		t.Fatal(again, err)
	}
	title, err := special.Load(ctx, db.cached)
	if err != nil || title.Value != "ok" {
		t.Fatal(title, err)
	}
}

func (db stores) shape(t *testing.T) {
	ctx := t.Context()
	type legacy struct {
		ID int `json:"id"`
	}
	type expanded struct {
		ID    int `json:"id"`
		Extra int `json:"ID"`
	}
	full := settings.Key[expanded]{Group: db.group, Name: "identifiers"}
	old := settings.Key[legacy]{Group: db.group, Name: full.Name}
	long := settings.Key[[2]int]{Group: db.group, Name: "pair"}
	short := settings.Key[[1]int]{Group: db.group, Name: long.Name}
	if err := db.cached.Apply(ctx, full.Set(0, expanded{1, 2}), long.Set(0, [2]int{1, 2})); err != nil {
		t.Fatal(err)
	}
	if v, err := old.Load(ctx, db.cached); err != nil || v.Value.ID != 1 {
		t.Error(v, err)
	}
	if err := db.cached.Apply(ctx, old.Set(1, legacy{3})); err == nil {
		t.Error("discarded case-sensitive extra field")
	}
	if err := db.cached.Apply(ctx, short.Set(1, [1]int{3})); err == nil {
		t.Error("truncated stored array")
	}
}

func (db stores) validation(t *testing.T) {
	ctx := t.Context()
	type delivery struct {
		Zones []string `json:"zones,omitempty"`
	}
	key := settings.Key[delivery]{Group: db.group, Name: "delivery", Validate: func(v delivery) error {
		if v.Zones == nil {
			return errors.New("missing zones")
		}
		return nil
	}}
	if err := db.cached.Apply(ctx, key.Set(0, delivery{[]string{}})); err == nil {
		t.Error("accepted a value that fails validation on read")
	}
}

func (db stores) concurrentWrites(t *testing.T) {
	ctx := t.Context()
	a := settings.Key[int]{Group: db.group, Name: "first"}
	b := settings.Key[int]{Group: db.group, Name: "second"}
	for _, v := range []int64{0, 1} {
		start := make(chan struct{})
		done := make(chan error, 2)
		go func() { <-start; done <- db.cached.Apply(ctx, a.Set(v, 1), b.Set(v, 1)) }()
		go func() { <-start; done <- db.direct.Apply(ctx, b.Set(v, 2), a.Set(v, 2)) }()
		close(start)
		e1, e2 := <-done, <-done
		if e1 == nil {
			e1, e2 = e2, e1
		}
		if !errors.Is(e1, settings.ErrConflict) || e2 != nil {
			t.Fatal(e1, e2)
		}
		var x, y settings.Snapshot[int]
		if err := db.direct.LoadMany(ctx, a.Into(&x), b.Into(&y)); err != nil || x != y || x.Version != v+1 {
			t.Fatal(x, y, err)
		}
	}
}

func (db stores) numbers(t *testing.T) {
	ctx := t.Context()
	const large int64 = 9007199254740993
	k := settings.Key[any]{Group: db.group, Name: "numbers"}
	data := map[string]any{"IDs": []any{large}, "Rate": 1.25}
	if err := db.cached.Apply(ctx, k.Set(0, data)); err != nil {
		t.Fatal(err)
	}
	v, err := k.Load(ctx, db.cached)
	if err != nil {
		t.Fatal(err)
	}
	m := v.Value.(map[string]any)
	if m["IDs"].([]any)[0] != json.Number("9007199254740993") || m["Rate"] != json.Number("1.25") {
		t.Fatalf("lossy decode: %#v", m)
	}
	if err := db.cached.Apply(ctx, k.Set(v.Version, v.Value)); err != nil {
		t.Fatal(err)
	}
	typed := settings.Key[struct {
		IDs  []int64
		Rate float64
	}]{Group: db.group, Name: k.Name}
	saved, err := typed.Load(ctx, db.direct)
	if err != nil || len(saved.Value.IDs) != 1 || saved.Value.IDs[0] != large || saved.Value.Rate != 1.25 {
		t.Fatal(saved, err)
	}
}
