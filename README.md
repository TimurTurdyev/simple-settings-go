# Simple Settings for Go

Store a flag, a list or a struct in SQL. Read a whole form in one query.
Save only the fields the user edited. Each key has its own version.

Go 1.27 or later. Bring a `*sql.DB` and your driver for PostgreSQL, MySQL 8
or SQLite with `json_valid`. The library has no third-party dependencies.

## Try it

Run `cd integration && go run ./example` from this checkout.
The [example](integration/example/main.go) opens an in-memory database.
Watch the read count stay at 2 when the shop page loads again. Resetting
the flag brings back the default and advances its version to 2.

## Read and write

Import `github.com/TimurTurdyev/simple-settings-go` as `settings`.
Call `store.CreateTable(ctx)` once to create `app_settings`.
Reuse the store across requests. The application owns the connection pool.

```go
store, err := settings.New(db, settings.Postgres, settings.WithCache(settings.CacheOptions{
    MaxBytes: 8 << 20,
    TTL:      5 * time.Minute,
    MaxIdle:  time.Minute,
}))
if err != nil {
    return err
}

title := settings.Key[string]{Group: "shop", Name: "title"}
orders := settings.Key[bool]{
    Group: "shop", Name: "open",
    Default: func() bool { return true },
}

var name settings.Snapshot[string]
var open settings.Snapshot[bool]
if err := store.LoadMany(ctx, title.Into(&name), orders.Into(&open)); err != nil {
    return err
}
return store.Apply(ctx, title.Set(name.Version, "Bakery"), orders.Set(open.Version, false))
```

For one key use `v, err := orders.Load(ctx, store)`. Keep `v.Version` with
the form. A missing key starts at version 0. Each successful write adds 1,
including `store.Apply(ctx, orders.Reset(v.Version))`. Reset keeps the
version in SQL. A stored false, zero or JSON null has `Set == true`.
A default has `Set == false`.

If a version is stale, the whole batch rolls back. Check
`errors.Is(err, settings.ErrConflict)` and use `errors.As` with a
`*settings.KeyError` to find the group and key. For concurrent SQLite
writers set a busy timeout on each connection.

## Structs

Use `Key[Delivery]` with ordinary JSON tags. A key is replaced in full.
A new field starts at its Go zero value. An older reader can still read
the fields it knows. Before replacing existing values, the store checks
only the keys being replaced and refuses to discard unknown fields.
An explicit reset clears the entire value.

The codec uses `encoding/json/v2` with case-sensitive field names.
Numbers in `any` (including nested maps and slices) decode as
`encoding/json.Number`. Use `n.Int64()` for an ID or `n.Float64()` for
a measurement. Concrete fields such as `int64` keep their declared type.
For dynamic values, use `any` or an alias (`type Value = any`). A distinct
interface (`type Value any`) uses the standard float64 conversion and
can round large integers.
Custom decoders handle their own unknown fields. Nil slices and maps
encode as null, durations as nanoseconds. Return fresh maps and slices
from `Default`. Keep `Validate func(T) error` free of side effects.
It runs on reads and on both sides of the JSON round trip before a write.

## Cache limits

Without `WithCache`, each call issues its own SELECT for the exact keys
requested. Use this mode to reload a form after another process saves it.
With caching enabled, `LoadMany` fetches missing groups in full.
Concurrent readers share pending queries in this mode. Different cached
groups may reflect different points in time.

A SELECT takes up to 999 parameters. One statement can read 998 keys in
one group, 499 pairs across groups, or 999 complete groups. Larger reads
use multiple statements and can span different points in time. A failed
read leaves every destination untouched. Writes always commit together.

`MaxBytes` budgets retained JSON, names and estimated overhead. The
least recently used group goes first. A group larger than the budget
skips the cache. `TTL` starts at load time and `MaxIdle` restarts on
access. Zero disables that timer. Expiry runs on access. See
`store.Stats()` for estimated bytes and hit, miss and eviction counts.

A write or conflict invalidates the affected groups in this store.
For other processes set a TTL or call `store.Invalidate("shop")` in
each one. `store.Flush()` clears the local cache.

## Tests

```sh
go vet ./... && go test -race ./...
cd integration
go vet ./... && go test -race ./...
```

Integration tests default to temporary SQLite databases. To test another
engine, set either `SETTINGS_TEST_POSTGRES` (pgx DSN) or `SETTINGS_TEST_MYSQL`
(go-sql-driver/mysql DSN) and run `go test -count=1 -run '^TestStore$' .`
in `integration`. Use a disposable database. Tests leave rows behind.
