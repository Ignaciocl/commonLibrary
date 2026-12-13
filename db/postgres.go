package db

import (
	"context"
	"database/sql"
	"fmt"

	_ "github.com/lib/pq"
)

type postgresDb[T Storable] struct {
	db    *sql.DB
	table string // validated and quoted
}

// CreateDB connects to url and returns a DB backed by table, creating the
// table if it does not exist. url is passed to lib/pq unchanged, so set
// sslmode (and any other options) in it yourself.
func CreateDB[T Storable](ctx context.Context, table string, url string) (DB[T], error) {
	conn, quoted, err := openTable(ctx, url, table,
		"id varchar(300) PRIMARY KEY NOT NULL, data json")
	if err != nil {
		return nil, err
	}
	return &postgresDb[T]{db: conn, table: quoted}, nil
}

func (p *postgresDb[T]) Insert(ctx context.Context, obj T) error {
	data, err := encode(obj)
	if err != nil {
		return err
	}
	return execAffecting(ctx, p.db, ErrAlreadyExists,
		fmt.Sprintf("INSERT INTO %s (id, data) VALUES ($1, $2) ON CONFLICT (id) DO NOTHING", p.table),
		obj.GetPrimaryKey(), data)
}

func (p *postgresDb[T]) Update(ctx context.Context, obj T) error {
	data, err := encode(obj)
	if err != nil {
		return err
	}
	return execAffecting(ctx, p.db, ErrNotFound,
		fmt.Sprintf("UPDATE %s SET data = $1 WHERE id = $2", p.table),
		data, obj.GetPrimaryKey())
}

func (p *postgresDb[T]) Delete(ctx context.Context, key string) (T, error) {
	return queryOne[T](ctx, p.db,
		fmt.Sprintf("DELETE FROM %s WHERE id = $1 RETURNING data", p.table), key)
}

func (p *postgresDb[T]) Get(ctx context.Context, key string) (T, error) {
	return queryOne[T](ctx, p.db,
		fmt.Sprintf("SELECT data FROM %s WHERE id = $1", p.table), key)
}

func (p *postgresDb[T]) GetAll(ctx context.Context) ([]T, error) {
	return queryMany[T](ctx, p.db,
		fmt.Sprintf("SELECT data FROM %s ORDER BY id", p.table))
}

func (p *postgresDb[T]) Close() error {
	return p.db.Close()
}
