package db

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"

	"github.com/lib/pq"
)

var identifierPattern = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]{0,62}$`)

// quoteTableName validates a table name (optionally "schema.table") and returns
// it quoted for safe interpolation into SQL. Table names cannot be bound as
// query parameters, so this is the only place user input reaches SQL text.
func quoteTableName(name string) (string, error) {
	parts := strings.Split(name, ".")
	if len(parts) > 2 {
		return "", fmt.Errorf("%w: %q", ErrInvalidTableName, name)
	}
	for i, p := range parts {
		if !identifierPattern.MatchString(p) {
			return "", fmt.Errorf("%w: %q", ErrInvalidTableName, name)
		}
		parts[i] = pq.QuoteIdentifier(p)
	}
	return strings.Join(parts, "."), nil
}

// openTable opens a connection pool for url, verifies connectivity, and
// creates the table with the given column definitions if it does not exist.
// The caller owns the DSN, including sslmode.
func openTable(ctx context.Context, url, table, columns string) (*sql.DB, string, error) {
	quoted, err := quoteTableName(table)
	if err != nil {
		return nil, "", err
	}
	conn, err := sql.Open("postgres", url)
	if err != nil {
		return nil, "", err
	}
	if err := conn.PingContext(ctx); err != nil {
		conn.Close()
		return nil, "", fmt.Errorf("db: connect: %w", err)
	}
	if _, err := conn.ExecContext(ctx, fmt.Sprintf("CREATE TABLE IF NOT EXISTS %s (%s)", quoted, columns)); err != nil {
		conn.Close()
		return nil, "", fmt.Errorf("db: create table %s: %w", table, err)
	}
	return conn, quoted, nil
}

// encode marshals obj for storage in a json column. It returns a string
// because lib/pq sends []byte parameters as bytea, which json columns reject.
func encode(obj any) (string, error) {
	b, err := json.Marshal(obj)
	if err != nil {
		return "", fmt.Errorf("db: marshal: %w", err)
	}
	return string(b), nil
}

// queryOne runs a query expected to return a single data column on one row.
func queryOne[T any](ctx context.Context, conn *sql.DB, query string, args ...any) (T, error) {
	var out T
	var raw []byte
	if err := conn.QueryRowContext(ctx, query, args...).Scan(&raw); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return out, ErrNotFound
		}
		return out, err
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		return out, fmt.Errorf("db: unmarshal: %w", err)
	}
	return out, nil
}

// queryMany runs a query returning a single data column and decodes every row.
func queryMany[T any](ctx context.Context, conn *sql.DB, query string, args ...any) ([]T, error) {
	rows, err := conn.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]T, 0)
	for rows.Next() {
		var raw []byte
		if err := rows.Scan(&raw); err != nil {
			return nil, err
		}
		var item T
		if err := json.Unmarshal(raw, &item); err != nil {
			return nil, fmt.Errorf("db: unmarshal: %w", err)
		}
		out = append(out, item)
	}
	return out, rows.Err()
}

// execAffecting runs a write and returns sentinel when it affected no rows.
func execAffecting(ctx context.Context, conn *sql.DB, sentinel error, query string, args ...any) error {
	res, err := conn.ExecContext(ctx, query, args...)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return sentinel
	}
	return nil
}
