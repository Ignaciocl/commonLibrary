package db_test

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"net"
	"os"
	"sync"
	"testing"
	"time"

	embeddedpostgres "github.com/fergusstrange/embedded-postgres"

	"github.com/Ignaciocl/commonLibrary/db"
)

// baseURL points at a real Postgres. Set POSTGRES_TEST_URL to use your own
// (it must include sslmode); otherwise an embedded server is started.
var baseURL string

func TestMain(m *testing.M) {
	if url := os.Getenv("POSTGRES_TEST_URL"); url != "" {
		baseURL = url
		os.Exit(m.Run())
	}

	port, err := freePort()
	if err != nil {
		fmt.Fprintln(os.Stderr, "find free port:", err)
		os.Exit(1)
	}
	dir, err := os.MkdirTemp("", "commonlib-pg-")
	if err != nil {
		fmt.Fprintln(os.Stderr, "temp dir:", err)
		os.Exit(1)
	}
	pg := embeddedpostgres.NewDatabase(embeddedpostgres.DefaultConfig().
		Port(uint32(port)).
		RuntimePath(dir).
		StartTimeout(2 * time.Minute).
		Logger(nil))
	if err := pg.Start(); err != nil {
		fmt.Fprintln(os.Stderr, "start embedded postgres:", err)
		os.Exit(1)
	}
	baseURL = fmt.Sprintf("postgres://postgres:postgres@localhost:%d/postgres?sslmode=disable", port)

	code := m.Run()
	_ = pg.Stop()
	_ = os.RemoveAll(dir)
	os.Exit(code)
}

func freePort() (int, error) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port, nil
}

type pet struct {
	ID    string `json:"id"`
	Name  string `json:"name"`
	Extra any    `json:"extra,omitempty"`
}

func (p pet) GetPrimaryKey() string { return p.ID }

type visit struct {
	Pet  string `json:"pet"`
	Date string `json:"date"`
	Note string `json:"note"`
}

func (v visit) GetPrimaryKey() string   { return v.Pet }
func (v visit) GetSecondaryKey() string { return v.Date }

// tableName gives each (sub)test its own table so cases are independent.
// It hashes the test name because Postgres identifiers max out at 63 bytes.
func tableName(t *testing.T) string {
	h := fnv.New64a()
	h.Write([]byte(t.Name()))
	return fmt.Sprintf("t_%x", h.Sum64())
}

func newPets(t *testing.T) db.DB[pet] {
	t.Helper()
	store, err := db.CreateDB[pet](context.Background(), tableName(t), baseURL)
	if err != nil {
		t.Fatalf("CreateDB: %v", err)
	}
	t.Cleanup(func() { store.Close() })
	// Start empty even when the table survives from an earlier run.
	existing, err := store.GetAll(context.Background())
	if err != nil {
		t.Fatalf("GetAll: %v", err)
	}
	for _, p := range existing {
		if _, err := store.Delete(context.Background(), p.ID); err != nil {
			t.Fatalf("Delete: %v", err)
		}
	}
	return store
}

func newVisits(t *testing.T) db.WithIndex[visit] {
	t.Helper()
	store, err := db.CreateDBWithIndex[visit](context.Background(), tableName(t)+"_idx", baseURL)
	if err != nil {
		t.Fatalf("CreateDBWithIndex: %v", err)
	}
	t.Cleanup(func() { store.Close() })
	existing, err := store.GetAll(context.Background())
	if err != nil {
		t.Fatalf("GetAll: %v", err)
	}
	for _, v := range existing {
		if _, err := store.DeletePrimary(context.Background(), v.Pet); err != nil {
			t.Fatalf("DeletePrimary: %v", err)
		}
	}
	return store
}

func seedVisits(t *testing.T, store db.WithIndex[visit], visits ...visit) {
	t.Helper()
	for _, v := range visits {
		if err := store.Insert(context.Background(), v); err != nil {
			t.Fatalf("Insert %+v: %v", v, err)
		}
	}
}

var (
	visitA1 = visit{Pet: "a", Date: "1", Note: "first"}
	visitA2 = visit{Pet: "a", Date: "2", Note: "second"}
	visitB1 = visit{Pet: "b", Date: "1", Note: "other"}
)

func TestCreateDB(t *testing.T) {
	t.Run("accepts a DSN that already has options", func(t *testing.T) {
		store, err := db.CreateDB[pet](context.Background(), tableName(t), baseURL+"&application_name=commonlib_test")

		if err != nil {
			t.Fatalf("CreateDB: %v", err)
		}
		store.Close()
	})

	t.Run("rejects an invalid table name", func(t *testing.T) {
		_, err := db.CreateDB[pet](context.Background(), "pets; DROP TABLE x", baseURL)

		if !errors.Is(err, db.ErrInvalidTableName) {
			t.Fatalf("error = %v, want ErrInvalidTableName", err)
		}
	})

	t.Run("returns an error when the database is unreachable", func(t *testing.T) {
		unreachable := "postgres://u:p@127.0.0.1:1/x?sslmode=disable&connect_timeout=2"

		_, err := db.CreateDB[pet](context.Background(), "pets", unreachable)

		if err == nil {
			t.Fatal("expected an error")
		}
	})
}

func TestInsert(t *testing.T) {
	t.Run("stores values containing quotes and SQL as plain data", func(t *testing.T) {
		pets := newPets(t)
		tricky := pet{ID: "o'brien", Name: `Rex "the" 'dog'; DROP TABLE x; --`}

		if err := pets.Insert(context.Background(), tricky); err != nil {
			t.Fatalf("Insert: %v", err)
		}

		got, err := pets.Get(context.Background(), tricky.ID)
		if err != nil || got != tricky {
			t.Fatalf("Get = %+v, %v; want %+v", got, err, tricky)
		}
	})

	t.Run("returns ErrAlreadyExists for a key that is taken", func(t *testing.T) {
		pets := newPets(t)
		if err := pets.Insert(context.Background(), pet{ID: "rex", Name: "Rex"}); err != nil {
			t.Fatalf("Insert: %v", err)
		}

		err := pets.Insert(context.Background(), pet{ID: "rex", Name: "Other"})

		if !errors.Is(err, db.ErrAlreadyExists) {
			t.Fatalf("error = %v, want ErrAlreadyExists", err)
		}
	})

	t.Run("returns an error and stores nothing for a value that cannot be marshaled", func(t *testing.T) {
		pets := newPets(t)

		err := pets.Insert(context.Background(), pet{ID: "bad", Extra: make(chan int)})

		if err == nil {
			t.Fatal("expected an error")
		}
		if all, err := pets.GetAll(context.Background()); err != nil || len(all) != 0 {
			t.Fatalf("GetAll = %+v, %v; want empty", all, err)
		}
	})

	t.Run("lets exactly one of many concurrent inserts of the same key win", func(t *testing.T) {
		pets := newPets(t)
		const workers = 20
		errs := make([]error, workers)
		var wg sync.WaitGroup
		for i := range workers {
			wg.Go(func() { errs[i] = pets.Insert(context.Background(), pet{ID: "rex", Name: fmt.Sprint(i)}) })
		}
		wg.Wait()

		wins := 0
		for _, err := range errs {
			switch {
			case err == nil:
				wins++
			case !errors.Is(err, db.ErrAlreadyExists):
				t.Errorf("unexpected Insert error: %v", err)
			}
		}
		if wins != 1 {
			t.Fatalf("%d inserts succeeded, want exactly 1", wins)
		}
	})
}

func TestUpdate(t *testing.T) {
	t.Run("replaces the stored value", func(t *testing.T) {
		pets := newPets(t)
		if err := pets.Insert(context.Background(), pet{ID: "rex", Name: "Rex"}); err != nil {
			t.Fatalf("Insert: %v", err)
		}

		if err := pets.Update(context.Background(), pet{ID: "rex", Name: "Max"}); err != nil {
			t.Fatalf("Update: %v", err)
		}

		if got, err := pets.Get(context.Background(), "rex"); err != nil || got.Name != "Max" {
			t.Fatalf("Get = %+v, %v; want Name Max", got, err)
		}
	})

	t.Run("returns ErrNotFound for a missing key", func(t *testing.T) {
		pets := newPets(t)

		err := pets.Update(context.Background(), pet{ID: "ghost"})

		if !errors.Is(err, db.ErrNotFound) {
			t.Fatalf("error = %v, want ErrNotFound", err)
		}
	})
}

func TestDelete(t *testing.T) {
	t.Run("removes the row and returns its value", func(t *testing.T) {
		pets := newPets(t)
		rex := pet{ID: "rex", Name: "Rex"}
		if err := pets.Insert(context.Background(), rex); err != nil {
			t.Fatalf("Insert: %v", err)
		}

		got, err := pets.Delete(context.Background(), "rex")

		if err != nil || got != rex {
			t.Fatalf("Delete = %+v, %v; want %+v", got, err, rex)
		}
		if _, err := pets.Get(context.Background(), "rex"); !errors.Is(err, db.ErrNotFound) {
			t.Fatalf("Get after Delete error = %v, want ErrNotFound", err)
		}
	})

	t.Run("returns ErrNotFound for a missing key", func(t *testing.T) {
		pets := newPets(t)

		_, err := pets.Delete(context.Background(), "ghost")

		if !errors.Is(err, db.ErrNotFound) {
			t.Fatalf("error = %v, want ErrNotFound", err)
		}
	})
}

func TestGet(t *testing.T) {
	t.Run("treats an injection attempt as a plain key", func(t *testing.T) {
		pets := newPets(t)
		if err := pets.Insert(context.Background(), pet{ID: "rex"}); err != nil {
			t.Fatalf("Insert: %v", err)
		}

		_, err := pets.Get(context.Background(), "x' OR '1'='1")

		if !errors.Is(err, db.ErrNotFound) {
			t.Fatalf("error = %v, want ErrNotFound", err)
		}
	})

	t.Run("returns context.Canceled for a canceled context", func(t *testing.T) {
		pets := newPets(t)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		_, err := pets.Get(ctx, "rex")

		if !errors.Is(err, context.Canceled) {
			t.Fatalf("error = %v, want context.Canceled", err)
		}
	})

	t.Run("returns a real error, not ErrNotFound, when the query fails", func(t *testing.T) {
		pets := newPets(t)
		pets.Close()

		_, err := pets.Get(context.Background(), "rex")

		if err == nil || errors.Is(err, db.ErrNotFound) {
			t.Fatalf("error = %v, want a non-ErrNotFound failure", err)
		}
	})
}

func TestConnections(t *testing.T) {
	// Postgres allows 100 connections by default; leaking one per write fails fast.
	t.Run("150 insert, update and delete cycles do not exhaust connections", func(t *testing.T) {
		pets := newPets(t)
		ctx := context.Background()

		for i := range 150 {
			p := pet{ID: fmt.Sprint(i), Name: "a"}
			if err := pets.Insert(ctx, p); err != nil {
				t.Fatalf("Insert #%d: %v", i, err)
			}
			p.Name = "b"
			if err := pets.Update(ctx, p); err != nil {
				t.Fatalf("Update #%d: %v", i, err)
			}
			if _, err := pets.Delete(ctx, p.ID); err != nil {
				t.Fatalf("Delete #%d: %v", i, err)
			}
		}
	})
}

func TestWithIndex(t *testing.T) {
	t.Run("Insert returns ErrAlreadyExists for a key pair that is taken", func(t *testing.T) {
		visits := newVisits(t)
		seedVisits(t, visits, visitA1)

		err := visits.Insert(context.Background(), visitA1)

		if !errors.Is(err, db.ErrAlreadyExists) {
			t.Fatalf("error = %v, want ErrAlreadyExists", err)
		}
	})

	t.Run("Update replaces the value for the key pair", func(t *testing.T) {
		visits := newVisits(t)
		seedVisits(t, visits, visitA1)
		edited := visit{Pet: "a", Date: "1", Note: "edited"}

		if err := visits.Update(context.Background(), edited); err != nil {
			t.Fatalf("Update: %v", err)
		}

		if got, err := visits.GetBoth(context.Background(), "a", "1"); err != nil || got != edited {
			t.Fatalf("GetBoth = %+v, %v; want %+v", got, err, edited)
		}
	})

	t.Run("GetBoth returns ErrNotFound for a missing key pair", func(t *testing.T) {
		visits := newVisits(t)
		seedVisits(t, visits, visitA1)

		_, err := visits.GetBoth(context.Background(), "a", "2")

		if !errors.Is(err, db.ErrNotFound) {
			t.Fatalf("error = %v, want ErrNotFound", err)
		}
	})

	t.Run("GetPrimary returns every row for the key ordered by secondary", func(t *testing.T) {
		visits := newVisits(t)
		seedVisits(t, visits, visitA2, visitB1, visitA1)

		got, err := visits.GetPrimary(context.Background(), "a")

		if err != nil || len(got) != 2 || got[0] != visitA1 || got[1] != visitA2 {
			t.Fatalf("GetPrimary = %+v, %v; want [a1 a2]", got, err)
		}
	})

	t.Run("GetSecondary returns every row for the secondary key ordered by primary", func(t *testing.T) {
		visits := newVisits(t)
		seedVisits(t, visits, visitB1, visitA2, visitA1)

		got, err := visits.GetSecondary(context.Background(), "1")

		if err != nil || len(got) != 2 || got[0] != visitA1 || got[1] != visitB1 {
			t.Fatalf("GetSecondary = %+v, %v; want [a1 b1]", got, err)
		}
	})

	t.Run("GetSecondary treats an injection attempt as a plain key", func(t *testing.T) {
		visits := newVisits(t)
		seedVisits(t, visits, visitA1)

		got, err := visits.GetSecondary(context.Background(), "x' OR '1'='1")

		if err != nil || len(got) != 0 {
			t.Fatalf("GetSecondary = %+v, %v; want no rows", got, err)
		}
	})

	t.Run("DeleteSpecific removes and returns only that row", func(t *testing.T) {
		visits := newVisits(t)
		seedVisits(t, visits, visitA1, visitA2)

		got, err := visits.DeleteSpecific(context.Background(), "a", "1")

		if err != nil || got != visitA1 {
			t.Fatalf("DeleteSpecific = %+v, %v; want %+v", got, err, visitA1)
		}
		if rest, err := visits.GetAll(context.Background()); err != nil || len(rest) != 1 || rest[0] != visitA2 {
			t.Fatalf("GetAll = %+v, %v; want [a2]", rest, err)
		}
	})

	t.Run("DeleteSpecific returns ErrNotFound for a missing key pair", func(t *testing.T) {
		visits := newVisits(t)

		_, err := visits.DeleteSpecific(context.Background(), "a", "1")

		if !errors.Is(err, db.ErrNotFound) {
			t.Fatalf("error = %v, want ErrNotFound", err)
		}
	})

	t.Run("DeletePrimary removes and returns every row for the key", func(t *testing.T) {
		visits := newVisits(t)
		seedVisits(t, visits, visitA1, visitA2, visitB1)

		got, err := visits.DeletePrimary(context.Background(), "a")

		if err != nil || len(got) != 2 {
			t.Fatalf("DeletePrimary = %+v, %v; want 2 rows", got, err)
		}
		if rest, err := visits.GetAll(context.Background()); err != nil || len(rest) != 1 || rest[0] != visitB1 {
			t.Fatalf("GetAll = %+v, %v; want [b1]", rest, err)
		}
	})
}
