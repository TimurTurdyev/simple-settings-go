// Package settings stores typed application settings in SQL and caches groups in memory.
package settings

import (
	"context"
	jsonv1 "encoding/json"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"unicode/utf8"
)

// Key describes one independently versioned value. Empty Group means "global".
// JSON numbers decoded into any use encoding/json.Number to preserve precision.
type Key[T any] struct {
	Group    string
	Name     string
	Default  func() T
	Validate func(T) error
}

// Snapshot distinguishes a stored value (including JSON null) from a default.
type Snapshot[T any] struct {
	Value   T
	Version int64
	Set     bool
}

type id struct {
	group, name string
}

func groupName(s string) string {
	if s == "" {
		return "global"
	}
	return s
}

func (k Key[T]) id() id {
	return id{groupName(k.Group), k.Name}
}

func (i id) check() error {
	for _, name := range []string{i.group, i.name} {
		if name == "" || len(name) > 255 || !utf8.ValidString(name) || strings.ContainsRune(name, 0) {
			return fmt.Errorf("settings: invalid group or key %q", name)
		}
	}
	return nil
}

// KeyError identifies a failed key in a batch. Use errors.As to inspect it.
type KeyError struct {
	Group string
	Name  string
	Err   error
}

func (e *KeyError) Error() string {
	return fmt.Sprintf("settings: group %q key %q: %v", e.Group, e.Name, e.Err)
}

func (e *KeyError) Unwrap() error { return e.Err }

func (i id) wrap(err error) error {
	return &KeyError{Group: i.group, Name: i.name, Err: err}
}

func (k Key[T]) fallback() T {
	if k.Default != nil {
		return k.Default()
	}
	var zero T
	return zero
}

func (k Key[T]) check(value T) error {
	if k.Validate != nil {
		return k.Validate(value)
	}
	return nil
}

var wire = json.JoinOptions(
	json.FormatNilMapAsNull(true),
	json.FormatNilSliceAsNull(true),
	jsonv1.FormatDurationAsNano(true),
	json.WithUnmarshalers(json.UnmarshalFromFunc(preserveNumber)),
)

func preserveNumber(d *jsontext.Decoder, dst *any) error {
	if d.PeekKind() == jsontext.KindNumber {
		*dst = jsonv1.Number("")
	}
	// Let the standard decoder fill the selected type, including nested values.
	return errors.ErrUnsupported
}

func decode[T any](raw string, strict bool) (T, error) {
	var v T
	if strings.TrimSpace(raw) == "null" {
		switch reflect.TypeFor[T]().Kind() {
		case reflect.Pointer, reflect.Map, reflect.Slice, reflect.Interface:
		default:
			switch any(&v).(type) {
			case json.Unmarshaler, json.UnmarshalerFrom:
			default:
				return v, fmt.Errorf("cannot decode null as %T", v)
			}
		}
	}
	err := json.Unmarshal([]byte(raw), &v, wire, json.RejectUnknownMembers(strict))
	return v, err
}

// Load returns the stored value or a fresh default with the current version.
func (k Key[T]) Load(ctx context.Context, store *Store) (Snapshot[T], error) {
	var result Snapshot[T]
	err := store.LoadMany(ctx, k.Into(&result))
	return result, err
}

// Target stages a typed result for LoadMany.
type Target struct {
	id    id
	stage func(record) (func(), error)
}

// Into names the destination for this key in a LoadMany call.
func (k Key[T]) Into(dst *Snapshot[T]) Target {
	return Target{k.id(), func(r record) (func(), error) {
		if dst == nil {
			return nil, fmt.Errorf("nil destination")
		}
		snapshot := Snapshot[T]{Version: r.version, Set: r.raw != ""}
		if snapshot.Set {
			v, err := decode[T](r.raw, false)
			if err != nil {
				return nil, err
			}
			snapshot.Value = v
		} else {
			snapshot.Value = k.fallback()
		}
		if err := k.check(snapshot.Value); err != nil {
			return nil, err
		}
		return func() { *dst = snapshot }, nil
	}}
}

// Change is a conditional write prepared by Key.Set or Key.Reset.
type Change struct {
	id         id
	version    int64
	prepare    func() (string, error)
	compatible func(string) error
}

// Set replaces the entire value if version matches and the stored fields are known.
func (k Key[T]) Set(version int64, value T) Change {
	return Change{
		id: k.id(), version: version,
		prepare: func() (string, error) {
			if err := k.check(value); err != nil {
				return "", err
			}
			raw, err := json.Marshal(value, wire)
			if err != nil {
				return "", err
			}
			encoded := string(raw)
			stored, err := decode[T](encoded, true)
			if err != nil {
				return "", err
			}
			return encoded, k.check(stored)
		},
		compatible: func(old string) error {
			_, err := decode[T](old, true)
			return err
		},
	}
}

// Reset restores the default while keeping a version for stale writers.
func (k Key[T]) Reset(version int64) Change {
	return Change{
		id: k.id(), version: version,
		prepare: func() (string, error) { return "", k.check(k.fallback()) },
	}
}
