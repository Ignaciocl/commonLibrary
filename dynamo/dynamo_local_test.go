package dynamo_test

import (
	"context"
	"errors"
	"testing"
	"time"

	gdynamo "github.com/guregu/dynamo/v2"

	"github.com/Ignaciocl/commonLibrary/dynamo"
)

// owner lives in a table with only a partition key.
type owner struct {
	ID   string `dynamo:"id,hash"`
	Name string `dynamo:"name"`
}

func (owner) GetTableId() string { return "id" }

// visit lives in a table with a partition key, a range key and a GSI.
type visit struct {
	Pet  string `dynamo:"pet,hash"`
	Date string `dynamo:"date,range"`
	Vet  string `dynamo:"vet" index:"by-vet,hash"`
	Note string `dynamo:"note"`
}

func (visit) GetTableId() string { return "pet" }

var (
	rexJan = visit{Pet: "rex", Date: "2026-01-10", Vet: "ana", Note: "checkup"}
	rexFeb = visit{Pet: "rex", Date: "2026-02-10", Vet: "bob", Note: "vaccine"}
	rexMar = visit{Pet: "rex", Date: "2026-03-10", Vet: "ana", Note: "checkup"}
	maxJan = visit{Pet: "max", Date: "2026-01-15", Vet: "ana", Note: "surgery"}
)

func newOwners(t *testing.T) *dynamo.Dynamo[owner] {
	t.Helper()
	table, err := dynamo.CreateDynamoTable[owner](context.Background(), tableName(t), newDB(endpoint))
	if err != nil {
		t.Fatalf("CreateDynamoTable: %v", err)
	}
	return &table
}

func newVisits(t *testing.T, seed ...visit) *dynamo.Dynamo[visit] {
	t.Helper()
	table, err := dynamo.CreateDynamoTable[visit](context.Background(), tableName(t), newDB(endpoint))
	if err != nil {
		t.Fatalf("CreateDynamoTable: %v", err)
	}
	for _, v := range seed {
		if err := table.Put(context.Background(), v); err != nil {
			t.Fatalf("Put %+v: %v", v, err)
		}
	}
	return &table
}

func assertVisits(t *testing.T, got []visit, err error, want ...visit) {
	t.Helper()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(got) != len(want) {
		t.Fatalf("got %d items %+v, want %d %+v", len(got), got, len(want), want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("item %d = %+v, want %+v", i, got[i], want[i])
		}
	}
}

func TestCreateDynamoTable(t *testing.T) {
	t.Run("creates a missing table that is ready to use", func(t *testing.T) {
		owners := newOwners(t)

		if err := owners.Put(context.Background(), owner{ID: "1", Name: "Ana"}); err != nil {
			t.Fatalf("Put on the new table: %v", err)
		}
	})

	t.Run("reuses an existing table and keeps its items", func(t *testing.T) {
		first := newOwners(t)
		if err := first.Put(context.Background(), owner{ID: "1", Name: "Ana"}); err != nil {
			t.Fatalf("Put: %v", err)
		}

		second := newOwners(t)

		if got, err := second.Get(context.Background(), "1"); err != nil || got.Name != "Ana" {
			t.Fatalf("Get = %+v, %v; want Ana", got, err)
		}
	})

	t.Run("returns an error when DynamoDB is unreachable", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()

		_, err := dynamo.CreateDynamoTable[owner](ctx, "owners", newDB("http://127.0.0.1:1"))

		if err == nil {
			t.Fatal("expected an error")
		}
	})
}

func TestPut(t *testing.T) {
	t.Run("replaces an item with the same key", func(t *testing.T) {
		owners := newOwners(t)
		if err := owners.Put(context.Background(), owner{ID: "1", Name: "Ana"}); err != nil {
			t.Fatalf("Put: %v", err)
		}

		if err := owners.Put(context.Background(), owner{ID: "1", Name: "Bob"}); err != nil {
			t.Fatalf("second Put: %v", err)
		}

		if got, err := owners.Get(context.Background(), "1"); err != nil || got.Name != "Bob" {
			t.Fatalf("Get = %+v, %v; want Bob", got, err)
		}
	})
}

func TestGet(t *testing.T) {
	t.Run("returns the stored item", func(t *testing.T) {
		owners := newOwners(t)
		ana := owner{ID: "1", Name: "Ana"}
		if err := owners.Put(context.Background(), ana); err != nil {
			t.Fatalf("Put: %v", err)
		}

		got, err := owners.Get(context.Background(), "1")

		if err != nil || got != ana {
			t.Fatalf("Get = %+v, %v; want %+v", got, err, ana)
		}
	})

	t.Run("returns ErrNotFound and a zero value for a missing item", func(t *testing.T) {
		owners := newOwners(t)

		got, err := owners.Get(context.Background(), "ghost")

		if !errors.Is(err, gdynamo.ErrNotFound) {
			t.Fatalf("error = %v, want ErrNotFound", err)
		}
		if got != (owner{}) {
			t.Fatalf("Get returned %+v, want zero value", got)
		}
	})

	t.Run("returns an item from a table with a range key", func(t *testing.T) {
		visits := newVisits(t, maxJan)

		got, err := visits.Get(context.Background(), "max", "2026-01-15")

		if err != nil || got != maxJan {
			t.Fatalf("Get = %+v, %v; want %+v", got, err, maxJan)
		}
	})

	t.Run("returns ErrRangeKeyRequired without a range key on a range-key table", func(t *testing.T) {
		visits := newVisits(t, maxJan)

		_, err := visits.Get(context.Background(), "max")

		if !errors.Is(err, dynamo.ErrRangeKeyRequired) {
			t.Fatalf("error = %v, want ErrRangeKeyRequired", err)
		}
	})

	t.Run("returns ErrNoRangeKey for a range key on a hash-only table", func(t *testing.T) {
		owners := newOwners(t)

		_, err := owners.Get(context.Background(), "1", "extra")

		if !errors.Is(err, dynamo.ErrNoRangeKey) {
			t.Fatalf("error = %v, want ErrNoRangeKey", err)
		}
	})

	t.Run("returns context.Canceled for a canceled context", func(t *testing.T) {
		owners := newOwners(t)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		_, err := owners.Get(ctx, "1")

		if !errors.Is(err, context.Canceled) {
			t.Fatalf("error = %v, want context.Canceled", err)
		}
	})
}

func TestQueryBy(t *testing.T) {
	t.Run("returns every item for the partition key in range-key order", func(t *testing.T) {
		visits := newVisits(t, rexMar, maxJan, rexJan, rexFeb)

		got, err := visits.QueryBy(context.Background(), dynamo.QueryOptions{KeyName: "pet", KeyValue: "rex"})

		assertVisits(t, got, err, rexJan, rexFeb, rexMar)
	})

	t.Run("returns items in descending order when Ascending is false", func(t *testing.T) {
		visits := newVisits(t, rexJan, rexFeb, rexMar)
		descending := false

		got, err := visits.QueryBy(context.Background(), dynamo.QueryOptions{
			KeyName: "pet", KeyValue: "rex", Ascending: &descending,
		})

		assertVisits(t, got, err, rexMar, rexFeb, rexJan)
	})

	t.Run("returns at most Limit items", func(t *testing.T) {
		visits := newVisits(t, rexJan, rexFeb, rexMar)

		got, err := visits.QueryBy(context.Background(), dynamo.QueryOptions{
			KeyName: "pet", KeyValue: "rex", Limit: 2,
		})

		assertVisits(t, got, err, rexJan, rexFeb)
	})

	t.Run("applies a BETWEEN range on the range key", func(t *testing.T) {
		visits := newVisits(t, rexJan, rexFeb, rexMar)
		between := dynamo.NewRangeData("date", dynamo.Between, "2026-02-01", "2026-03-31")

		got, err := visits.QueryBy(context.Background(), dynamo.QueryOptions{
			KeyName: "pet", KeyValue: "rex", Range: &between,
		})

		assertVisits(t, got, err, rexFeb, rexMar)
	})

	t.Run("applies a BEGINS_WITH range on the range key", func(t *testing.T) {
		visits := newVisits(t, rexJan, rexFeb, rexMar)
		february := dynamo.NewRangeData("date", dynamo.BeginsWith, "2026-02")

		got, err := visits.QueryBy(context.Background(), dynamo.QueryOptions{
			KeyName: "pet", KeyValue: "rex", Range: &february,
		})

		assertVisits(t, got, err, rexFeb)
	})

	t.Run("applies a filter to the matched items", func(t *testing.T) {
		visits := newVisits(t, rexJan, rexFeb, rexMar)

		got, err := visits.QueryBy(context.Background(), dynamo.QueryOptions{
			KeyName: "pet", KeyValue: "rex",
			Filter: dynamo.FilterData{FilterQuery: "note = ?", FilterValues: []any{"checkup"}},
		})

		assertVisits(t, got, err, rexJan, rexMar)
	})

	t.Run("queries a global secondary index", func(t *testing.T) {
		visits := newVisits(t, rexJan, rexFeb, maxJan)

		got, err := visits.QueryBy(context.Background(), dynamo.QueryOptions{
			KeyName: "vet", KeyValue: "bob", IndexName: "by-vet",
		})

		assertVisits(t, got, err, rexFeb)
	})

	t.Run("fails without a key name", func(t *testing.T) {
		visits := newVisits(t)

		_, err := visits.QueryBy(context.Background(), dynamo.QueryOptions{KeyValue: "rex"})

		if err == nil {
			t.Fatal("expected an error")
		}
	})

	t.Run("rejects an unsupported range operator", func(t *testing.T) {
		visits := newVisits(t)
		bogus := dynamo.NewRangeData("date", dynamo.Operator("NOPE"), "x")

		_, err := visits.QueryBy(context.Background(), dynamo.QueryOptions{
			KeyName: "pet", KeyValue: "rex", Range: &bogus,
		})

		if err == nil {
			t.Fatal("expected an error")
		}
	})
}

func TestScan(t *testing.T) {
	t.Run("returns every item without a filter", func(t *testing.T) {
		visits := newVisits(t, rexJan, maxJan)

		got, err := visits.Scan(context.Background(), dynamo.FilterData{})

		if err != nil || len(got) != 2 {
			t.Fatalf("Scan = %+v, %v; want 2 items", got, err)
		}
	})

	t.Run("returns only the items that match the filter", func(t *testing.T) {
		visits := newVisits(t, rexJan, rexFeb, maxJan)

		got, err := visits.Scan(context.Background(), dynamo.FilterData{
			FilterQuery: "vet = ?", FilterValues: []any{"bob"},
		})

		assertVisits(t, got, err, rexFeb)
	})
}

func TestDelete(t *testing.T) {
	t.Run("removes the item and returns its old value", func(t *testing.T) {
		owners := newOwners(t)
		ana := owner{ID: "1", Name: "Ana"}
		if err := owners.Put(context.Background(), ana); err != nil {
			t.Fatalf("Put: %v", err)
		}

		got, err := owners.Delete(context.Background(), "1")

		if err != nil || got != ana {
			t.Fatalf("Delete = %+v, %v; want %+v", got, err, ana)
		}
		if _, err := owners.Get(context.Background(), "1"); !errors.Is(err, gdynamo.ErrNotFound) {
			t.Fatalf("Get after Delete error = %v, want ErrNotFound", err)
		}
	})

	t.Run("returns ErrNotFound for a missing item", func(t *testing.T) {
		owners := newOwners(t)

		_, err := owners.Delete(context.Background(), "ghost")

		if !errors.Is(err, gdynamo.ErrNotFound) {
			t.Fatalf("error = %v, want ErrNotFound", err)
		}
	})

	t.Run("removes an item from a table with a range key", func(t *testing.T) {
		visits := newVisits(t, maxJan)

		got, err := visits.Delete(context.Background(), "max", "2026-01-15")

		if err != nil || got != maxJan {
			t.Fatalf("Delete = %+v, %v; want %+v", got, err, maxJan)
		}
		if _, err := visits.Get(context.Background(), "max", "2026-01-15"); !errors.Is(err, gdynamo.ErrNotFound) {
			t.Fatalf("Get after Delete error = %v, want ErrNotFound", err)
		}
	})

	t.Run("returns ErrRangeKeyRequired without a range key on a range-key table", func(t *testing.T) {
		visits := newVisits(t, maxJan)

		_, err := visits.Delete(context.Background(), "max")

		if !errors.Is(err, dynamo.ErrRangeKeyRequired) {
			t.Fatalf("error = %v, want ErrRangeKeyRequired", err)
		}
		if _, err := visits.Get(context.Background(), "max", "2026-01-15"); err != nil {
			t.Fatalf("item should still exist, Get error = %v", err)
		}
	})

	t.Run("returns ErrNoRangeKey for a range key on a hash-only table", func(t *testing.T) {
		owners := newOwners(t)

		_, err := owners.Delete(context.Background(), "1", "extra")

		if !errors.Is(err, dynamo.ErrNoRangeKey) {
			t.Fatalf("error = %v, want ErrNoRangeKey", err)
		}
	})
}
