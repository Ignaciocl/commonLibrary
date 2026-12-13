package db_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"strings"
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

// tableName gives each test its own table so tests are independent.
func tableName(t *testing.T) string {
	return "t_" + strings.ToLower(strings.NewReplacer("/", "_", "-", "_").Replace(t.Name()))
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

// Issue: keys and payloads were spliced into SQL, so quotes broke queries and
// crafted keys could change their meaning.
func TestQuotesAndInjectionAreTreatedAsData(t *testing.T) {
	ctx := context.Background()
	pets := newPets(t)

	tricky := pet{ID: "o'brien", Name: `Rex "the" 'dog'; DROP TABLE x; --`}
	if err := pets.Insert(ctx, tricky); err != nil {
		t.Fatalf("Insert: %v", err)
	}
	got, err := pets.Get(ctx, tricky.ID)
	if err != nil || got != tricky {
		t.Fatalf("Get = %+v, %v; want %+v", got, err, tricky)
	}
	if _, err := pets.Get(ctx, "x' OR '1'='1"); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("Get(injection) error = %v, want ErrNotFound", err)
	}

	visits := newVisits(t)
	if err := visits.Insert(ctx, visit{Pet: "rex", Date: "2026-01-01"}); err != nil {
		t.Fatalf("Insert visit: %v", err)
	}
	if got, err := visits.GetSecondary(ctx, "x' OR '1'='1"); err != nil || len(got) != 0 {
		t.Fatalf("GetSecondary(injection) = %+v, %v; want no rows", got, err)
	}
}

// Issue: writes used Query without closing the rows, leaking one connection
// per call until Postgres refused new clients (max_connections defaults to 100).
func TestManyWritesDoNotExhaustConnections(t *testing.T) {
	ctx := context.Background()
	pets := newPets(t)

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
}

// Issue: Insert/Update/Delete returned nothing, so failures were invisible.
func TestWriteFailuresAreReported(t *testing.T) {
	ctx := context.Background()
	pets := newPets(t)
	rex := pet{ID: "rex", Name: "Rex"}

	if err := pets.Insert(ctx, rex); err != nil {
		t.Fatalf("Insert: %v", err)
	}
	if err := pets.Insert(ctx, pet{ID: "rex", Name: "Other"}); !errors.Is(err, db.ErrAlreadyExists) {
		t.Errorf("duplicate Insert error = %v, want ErrAlreadyExists", err)
	}
	if err := pets.Update(ctx, pet{ID: "ghost"}); !errors.Is(err, db.ErrNotFound) {
		t.Errorf("Update(missing) error = %v, want ErrNotFound", err)
	}
	if _, err := pets.Delete(ctx, "ghost"); !errors.Is(err, db.ErrNotFound) {
		t.Errorf("Delete(missing) error = %v, want ErrNotFound", err)
	}
	if err := pets.Insert(ctx, pet{ID: "bad", Extra: make(chan int)}); err == nil {
		t.Errorf("Insert of unmarshalable value returned nil error")
	}

	all, err := pets.GetAll(ctx)
	if err != nil || len(all) != 1 || all[0] != rex {
		t.Fatalf("GetAll = %+v, %v; want only %+v", all, err, rex)
	}
}

// Issue: the indexed table inherited Get/Delete from the single-key table,
// which scanned 2 columns from a 3-column table and always failed.
func TestWithIndexLookupsAndDeletes(t *testing.T) {
	ctx := context.Background()
	visits := newVisits(t)
	a1 := visit{Pet: "a", Date: "1", Note: "first"}
	a2 := visit{Pet: "a", Date: "2", Note: "second"}
	b1 := visit{Pet: "b", Date: "1", Note: "other"}
	for _, v := range []visit{a1, a2, b1} {
		if err := visits.Insert(ctx, v); err != nil {
			t.Fatalf("Insert %+v: %v", v, err)
		}
	}

	a1.Note = "edited"
	if err := visits.Update(ctx, a1); err != nil {
		t.Fatalf("Update: %v", err)
	}
	if got, err := visits.GetBoth(ctx, "a", "1"); err != nil || got != a1 {
		t.Fatalf("GetBoth = %+v, %v; want %+v", got, err, a1)
	}
	if got, err := visits.GetPrimary(ctx, "a"); err != nil || len(got) != 2 || got[0] != a1 || got[1] != a2 {
		t.Fatalf("GetPrimary = %+v, %v; want [a1 a2]", got, err)
	}
	if got, err := visits.GetSecondary(ctx, "1"); err != nil || len(got) != 2 || got[0] != a1 || got[1] != b1 {
		t.Fatalf("GetSecondary = %+v, %v; want [a1 b1]", got, err)
	}

	if got, err := visits.DeleteSpecific(ctx, "a", "1"); err != nil || got != a1 {
		t.Fatalf("DeleteSpecific = %+v, %v; want %+v", got, err, a1)
	}
	if _, err := visits.DeleteSpecific(ctx, "a", "1"); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("second DeleteSpecific error = %v, want ErrNotFound", err)
	}
	if got, err := visits.DeletePrimary(ctx, "a"); err != nil || len(got) != 1 || got[0] != a2 {
		t.Fatalf("DeletePrimary = %+v, %v; want [a2]", got, err)
	}
	if got, err := visits.GetAll(ctx); err != nil || len(got) != 1 || got[0] != b1 {
		t.Fatalf("GetAll = %+v, %v; want [b1]", got, err)
	}
}

// Issue: Get reported every failure (including real query errors) as
// ErrNotFound, and there was no way to cancel a call.
func TestGetSeparatesNotFoundFromFailures(t *testing.T) {
	pets := newPets(t)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := pets.Get(ctx, "rex"); !errors.Is(err, context.Canceled) {
		t.Errorf("Get(canceled ctx) error = %v, want context.Canceled", err)
	}

	pets.Close()
	_, err := pets.Get(context.Background(), "rex")
	if err == nil || errors.Is(err, db.ErrNotFound) {
		t.Errorf("Get(closed db) error = %v, want a non-ErrNotFound failure", err)
	}
}

// Issue: the constructor appended "?sslmode=disable" to any URL, broke DSNs
// that already had options, ignored connection failures, and spliced the table
// name into SQL unchecked.
func TestCreateDBValidatesInputsAndRespectsDSN(t *testing.T) {
	ctx := context.Background()

	withOptions := baseURL + "&application_name=commonlib_test"
	store, err := db.CreateDB[pet](ctx, tableName(t), withOptions)
	if err != nil {
		t.Fatalf("CreateDB with extra DSN options: %v", err)
	}
	store.Close()

	if _, err := db.CreateDB[pet](ctx, "pets; DROP TABLE x", baseURL); !errors.Is(err, db.ErrInvalidTableName) {
		t.Errorf("CreateDB(bad name) error = %v, want ErrInvalidTableName", err)
	}

	unreachable := "postgres://u:p@127.0.0.1:1/x?sslmode=disable&connect_timeout=2"
	if _, err := db.CreateDBWithIndex[visit](ctx, "visits", unreachable); err == nil {
		t.Errorf("CreateDBWithIndex(unreachable) returned nil error")
	}
}

// Issue: Insert checked for the row and then inserted, so concurrent inserts of
// the same key raced. Exactly one must win.
func TestConcurrentInsertsOfSameKeyStoreOnce(t *testing.T) {
	ctx := context.Background()
	pets := newPets(t)

	const workers = 20
	errs := make([]error, workers)
	var wg sync.WaitGroup
	for i := range workers {
		wg.Go(func() { errs[i] = pets.Insert(ctx, pet{ID: "rex", Name: fmt.Sprint(i)}) })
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
}
