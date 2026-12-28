package settings

import (
	"context"
	"database/sql"
	"fmt"
	"strconv"
	"strings"
)

// Dialect selects the SQL syntax independently of the driver name.
type Dialect string

const (
	SQLite   Dialect = "sqlite"
	Postgres Dialect = "postgres"
	MySQL    Dialect = "mysql"
)

// CreateTable creates app_settings if absent. It never rewrites an existing schema.
func (s *Store) CreateTable(ctx context.Context) error {
	var keyType, payload, engine string
	switch s.dialect {
	case SQLite:
		keyType, payload = "TEXT", "TEXT CHECK (payload IS NULL OR json_valid(payload))"
	case Postgres:
		keyType, payload = "TEXT", "JSONB"
	case MySQL:
		keyType, payload, engine = "VARBINARY(255)", "JSON", " ENGINE=InnoDB"
	}
	query := fmt.Sprintf("CREATE TABLE IF NOT EXISTS app_settings ("+
		"group_name %[1]s NOT NULL, key_name %[1]s NOT NULL, payload %[2]s, "+
		"version BIGINT NOT NULL CHECK (version > 0), PRIMARY KEY (group_name, key_name))%[3]s", keyType, payload, engine)
	_, err := s.db.ExecContext(ctx, query)
	if err != nil {
		return fmt.Errorf("settings: create table: %w", err)
	}
	return nil
}

// An empty string represents SQL NULL. A JSON string always includes quotes.
type record struct {
	raw     string
	version int64
}

type group map[string]record
type groups map[string]group

func (s *Store) param(n int) string {
	if s.dialect == Postgres {
		return "$" + strconv.Itoa(n)
	}
	return "?"
}

func (s *Store) readGroups(ctx context.Context, names []string) (groups, error) {
	result := make(groups, len(names))
	args := make([]any, len(names))
	placeholders := make([]string, len(names))
	for i, name := range names {
		args[i] = name
		placeholders[i] = s.param(i + 1)
		result[name] = make(group)
	}
	query := "SELECT group_name, key_name, payload, version FROM app_settings WHERE group_name IN (" + strings.Join(placeholders, ",") + ")"
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("settings: load: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var name, key string
		var raw sql.NullString
		var version int64
		if err := rows.Scan(&name, &key, &raw, &version); err != nil {
			return nil, fmt.Errorf("settings: scan: %w", err)
		}
		if result[name] == nil {
			return nil, fmt.Errorf("settings: unexpected group %q", name)
		}
		result[name][key] = record{raw.String, version}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("settings: rows: %w", err)
	}
	return result, nil
}

func (s *Store) write(ctx context.Context, tx *sql.Tx, w write) error {
	var value any
	if w.raw != "" {
		value = w.raw
	}
	var result sql.Result
	var err error
	if w.version == 0 {
		query := "INSERT INTO app_settings (group_name, key_name, payload, version) VALUES (" +
			s.param(1) + "," + s.param(2) + "," + s.param(3) + ",1)"
		if s.dialect != MySQL {
			query += " ON CONFLICT (group_name, key_name) DO NOTHING"
		}
		result, err = tx.ExecContext(ctx, query, w.group, w.name, value)
		if err != nil && s.dialect == MySQL {
			// MySQL reports duplicate keys through driver-specific errors.
			var exists int
			if tx.QueryRowContext(ctx, "SELECT 1 FROM app_settings WHERE group_name=? AND key_name=?", w.group, w.name).Scan(&exists) == nil {
				return ErrConflict
			}
		}
	} else {
		query := "UPDATE app_settings SET payload=" + s.param(1) + ", version=version+1" +
			" WHERE group_name=" + s.param(2) + " AND key_name=" + s.param(3) + " AND version=" + s.param(4)
		result, err = tx.ExecContext(ctx, query, value, w.group, w.name, w.version)
	}
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return ErrConflict
	}
	return nil
}
