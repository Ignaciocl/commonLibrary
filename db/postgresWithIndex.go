package db

import (
	"context"
	"database/sql"
	"fmt"
)

type postgresWithIndex[T StorableIndex] struct {
	db    *sql.DB
	table string // validated and quoted
}

// CreateDBWithIndex connects to url and returns a WithIndex backed by table,
// creating the table if it does not exist. url is passed to lib/pq unchanged,
// so set sslmode (and any other options) in it yourself.
func CreateDBWithIndex[T StorableIndex](ctx context.Context, table string, url string) (WithIndex[T], error) {
	conn, quoted, err := openTable(ctx, url, table,
		"id varchar(300), secondary varchar(300), data json, PRIMARY KEY (id, secondary)")
	if err != nil {
		return nil, err
	}
	return &postgresWithIndex[T]{db: conn, table: quoted}, nil
}

func (p *postgresWithIndex[T]) Insert(ctx context.Context, obj T) error {
	data, err := encode(obj)
	if err != nil {
		return err
	}
	return execAffecting(ctx, p.db, ErrAlreadyExists,
		fmt.Sprintf("INSERT INTO %s (id, secondary, data) VALUES ($1, $2, $3) ON CONFLICT (id, secondary) DO NOTHING", p.table),
		obj.GetPrimaryKey(), obj.GetSecondaryKey(), data)
}

func (p *postgresWithIndex[T]) Update(ctx context.Context, obj T) error {
	data, err := encode(obj)
	if err != nil {
		return err
	}
	return execAffecting(ctx, p.db, ErrNotFound,
		fmt.Sprintf("UPDATE %s SET data = $1 WHERE id = $2 AND secondary = $3", p.table),
		data, obj.GetPrimaryKey(), obj.GetSecondaryKey())
}

func (p *postgresWithIndex[T]) GetAll(ctx context.Context) ([]T, error) {
	return queryMany[T](ctx, p.db,
		fmt.Sprintf("SELECT data FROM %s ORDER BY id, secondary", p.table))
}

func (p *postgresWithIndex[T]) GetBoth(ctx context.Context, key, secondary string) (T, error) {
	return queryOne[T](ctx, p.db,
		fmt.Sprintf("SELECT data FROM %s WHERE id = $1 AND secondary = $2", p.table), key, secondary)
}

func (p *postgresWithIndex[T]) GetPrimary(ctx context.Context, key string) ([]T, error) {
	return queryMany[T](ctx, p.db,
		fmt.Sprintf("SELECT data FROM %s WHERE id = $1 ORDER BY secondary", p.table), key)
}

func (p *postgresWithIndex[T]) GetSecondary(ctx context.Context, secondary string) ([]T, error) {
	return queryMany[T](ctx, p.db,
		fmt.Sprintf("SELECT data FROM %s WHERE secondary = $1 ORDER BY id", p.table), secondary)
}

func (p *postgresWithIndex[T]) DeleteSpecific(ctx context.Context, key, secondary string) (T, error) {
	return queryOne[T](ctx, p.db,
		fmt.Sprintf("DELETE FROM %s WHERE id = $1 AND secondary = $2 RETURNING data", p.table), key, secondary)
}

func (p *postgresWithIndex[T]) DeletePrimary(ctx context.Context, key string) ([]T, error) {
	return queryMany[T](ctx, p.db,
		fmt.Sprintf("DELETE FROM %s WHERE id = $1 RETURNING data", p.table), key)
}

func (p *postgresWithIndex[T]) Close() error {
	return p.db.Close()
}
