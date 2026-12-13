package dynamo_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	gdynamo "github.com/guregu/dynamo/v2"

	"github.com/Ignaciocl/commonLibrary/dynamo"
)

type pet struct {
	Owner string `dynamo:"owner,hash"`
	Born  string `dynamo:"born,range"`
	Name  string `dynamo:"name"`
}

func (pet) GetTableId() string { return "owner" }

// fakeDynamo answers DescribeTable as ACTIVE and delegates every other action
// to handle. It records the actions it saw.
type fakeDynamo struct {
	mu      sync.Mutex
	actions []string
}

func (f *fakeDynamo) start(t *testing.T, handle func(action string, req map[string]any, w http.ResponseWriter)) *gdynamo.DB {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, action, _ := strings.Cut(r.Header.Get("X-Amz-Target"), ".")
		f.mu.Lock()
		f.actions = append(f.actions, action)
		f.mu.Unlock()
		body, _ := io.ReadAll(r.Body)
		var req map[string]any
		_ = json.Unmarshal(body, &req)
		if action == "DescribeTable" {
			io.WriteString(w, `{"Table":{"TableName":"pets","TableStatus":"ACTIVE"}}`)
			return
		}
		handle(action, req, w)
	}))
	t.Cleanup(srv.Close)
	return gdynamo.New(aws.Config{
		Region:       "us-east-1",
		Credentials:  credentials.NewStaticCredentialsProvider("test", "test", ""),
		BaseEndpoint: aws.String(srv.URL),
	})
}

func (f *fakeDynamo) saw(action string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, a := range f.actions {
		if a == action {
			return true
		}
	}
	return false
}

// Get on a missing item must surface a not-found error callers can detect
// with errors.Is, and return the zero value.
func TestGetMissingItemReturnsNotFound(t *testing.T) {
	fake := &fakeDynamo{}
	db := fake.start(t, func(action string, _ map[string]any, w http.ResponseWriter) {
		if action != "GetItem" {
			t.Errorf("unexpected action %s", action)
		}
		io.WriteString(w, `{}`) // no Item
	})

	table, err := dynamo.CreateDynamoTable[pet](context.Background(), "pets", db)
	if err != nil {
		t.Fatalf("CreateDynamoTable: %v", err)
	}

	got, err := table.Get(context.Background(), "nobody")
	if !errors.Is(err, gdynamo.ErrNotFound) {
		t.Fatalf("Get error = %v, want ErrNotFound", err)
	}
	if got != (pet{}) {
		t.Fatalf("Get returned %+v, want zero value", got)
	}
}

// QueryBy must validate its options before calling DynamoDB, and a BETWEEN
// range built with NewRangeData must send both bounds.
func TestQueryByValidatesKeyAndSendsBetweenBounds(t *testing.T) {
	fake := &fakeDynamo{}
	db := fake.start(t, func(action string, req map[string]any, w http.ResponseWriter) {
		cond, _ := req["KeyConditions"].(map[string]any)["born"].(map[string]any)
		if cond["ComparisonOperator"] != "BETWEEN" {
			t.Errorf("range operator = %v, want BETWEEN", cond["ComparisonOperator"])
		}
		if values, _ := cond["AttributeValueList"].([]any); len(values) != 2 {
			t.Errorf("BETWEEN sent %d values, want 2", len(values))
		}
		io.WriteString(w, `{"Items":[{"owner":{"S":"ana"},"born":{"S":"2020"},"name":{"S":"rex"}}]}`)
	})

	table, err := dynamo.CreateDynamoTable[pet](context.Background(), "pets", db)
	if err != nil {
		t.Fatalf("CreateDynamoTable: %v", err)
	}

	if _, err := table.QueryBy(context.Background(), dynamo.QueryOptions{KeyValue: "ana"}); err == nil {
		t.Fatal("QueryBy without KeyName should fail")
	}
	if fake.saw("Query") {
		t.Fatal("QueryBy without KeyName must not reach DynamoDB")
	}

	between := dynamo.NewRangeData("born", dynamo.Between, "2019", "2021")
	got, err := table.QueryBy(context.Background(), dynamo.QueryOptions{
		KeyName: "owner", KeyValue: "ana", Range: &between,
	})
	if err != nil {
		t.Fatalf("QueryBy: %v", err)
	}
	if len(got) != 1 || got[0] != (pet{Owner: "ana", Born: "2020", Name: "rex"}) {
		t.Fatalf("QueryBy returned %+v", got)
	}
}
