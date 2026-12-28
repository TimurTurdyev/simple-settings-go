package main

import (
	"context"
	"database/sql"
	"fmt"
	"log"
	"time"

	settings "github.com/TimurTurdyev/simple-settings-go"
	_ "modernc.org/sqlite"
)

func main() {
	if err := run(context.Background()); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context) error {
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		return err
	}
	defer func() {
		if err := db.Close(); err != nil {
			log.Print(err)
		}
	}()
	db.SetMaxOpenConns(1)

	store, err := settings.New(db, settings.SQLite, settings.WithCache(settings.CacheOptions{
		MaxBytes: 8 << 20,
		TTL:      5 * time.Minute,
		MaxIdle:  time.Minute,
	}))
	if err != nil {
		return err
	}
	if err := store.CreateTable(ctx); err != nil {
		return err
	}

	title := settings.Key[string]{Group: "shop", Name: "title"}
	orders := settings.Key[bool]{
		Group: "shop", Name: "open",
		Default: func() bool { return true },
	}
	var name settings.Snapshot[string]
	var open settings.Snapshot[bool]
	load := func() error {
		if err := store.LoadMany(ctx, title.Into(&name), orders.Into(&open)); err != nil {
			return err
		}
		fmt.Printf("shop=%q open=%t set=%t version=%d reads=%d\n",
			name.Value, open.Value, open.Set, open.Version, store.Stats().Loads)
		return nil
	}

	if err := load(); err != nil {
		return err
	}
	if err := store.Apply(ctx, title.Set(name.Version, "Bakery"), orders.Set(open.Version, false)); err != nil {
		return err
	}
	if err := load(); err != nil {
		return err
	}
	if err := load(); err != nil {
		return err
	}
	if err := store.Apply(ctx, orders.Reset(open.Version)); err != nil {
		return err
	}
	return load()
}
