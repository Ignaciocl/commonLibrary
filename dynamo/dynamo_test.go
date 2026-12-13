package dynamo

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/guregu/dynamo/v2"
)

type testRecord struct {
	ID    string `dynamo:"id,hash"`
	Sort  string `dynamo:"sort,range"`
	Value string `dynamo:"value"`
}

func (testRecord) GetTableId() string { return "id" }

func TestDynamoItemAndCollectionOperations(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		request := readDynamoRequest(t, r)
		switch dynamoAction(r) {
		case "PutItem":
			if request["TableName"] != "records" {
				t.Errorf("unexpected table name: %v", request["TableName"])
			}
			io.WriteString(w, `{}`)
		case "GetItem":
			if request["Key"].(map[string]any)["id"].(map[string]any)["S"] != "record-1" {
				t.Errorf("unexpected GetItem key: %#v", request["Key"])
			}
			io.WriteString(w, `{"Item":{"id":{"S":"record-1"},"sort":{"S":"2025-01"},"value":{"S":"saved"}}}`)
		case "DeleteItem":
			io.WriteString(w, `{"Attributes":{"id":{"S":"record-1"},"sort":{"S":"2025-01"},"value":{"S":"saved"}}}`)
		case "Query":
			if request["IndexName"] != "by-value" {
				t.Errorf("query options were not applied: %#v", request)
			}
			if request["ScanIndexForward"] != false {
				t.Errorf("descending order was not applied: %#v", request)
			}
			if request["FilterExpression"] == nil {
				t.Errorf("query filter was not applied: %#v", request)
			}
			if _, ok := request["KeyConditions"].(map[string]any)["sort"]; !ok {
				t.Errorf("range condition was not applied: %#v", request["KeyConditions"])
			}
			io.WriteString(w, `{"Items":[{"id":{"S":"record-1"},"sort":{"S":"2025-01"},"value":{"S":"saved"}}]}`)
		case "Scan":
			if request["FilterExpression"] == nil {
				t.Errorf("scan filter was not applied: %#v", request)
			}
			if values := request["ExpressionAttributeValues"].(map[string]any); values[":v0"].(map[string]any)["S"] != "saved" {
				t.Errorf("scan filter values were not expanded: %#v", values)
			}
			io.WriteString(w, `{"Items":[{"id":{"S":"record-1"},"sort":{"S":"2025-01"},"value":{"S":"saved"}}]}`)
		default:
			t.Errorf("unexpected DynamoDB action: %s", dynamoAction(r))
			http.Error(w, "unexpected operation", http.StatusBadRequest)
		}
	}))
	defer server.Close()

	table := &Dynamo[testRecord]{table: newTestDB(server.URL).Table("records")}
	var client Table[testRecord] = table
	record := testRecord{ID: "record-1", Sort: "2025-01", Value: "saved"}

	if err := client.Put(context.Background(), record); err != nil {
		t.Fatalf("Put returned error: %v", err)
	}

	got, err := client.Get(context.Background(), record.ID)
	if err != nil {
		t.Fatalf("Get returned error: %v", err)
	}
	if got != record {
		t.Errorf("Get returned %#v, want %#v", got, record)
	}

	descending := false
	results, err := client.QueryBy(context.Background(), QueryOptions{
		KeyName:   "id",
		KeyValue:  record.ID,
		IndexName: "by-value",
		Filter:    FilterData{FilterQuery: "value = ?", FilterValues: []any{"saved"}},
		Range:     rangeDataPtr(NewRangeData("sort", GreaterOrEqual, "2024-01")),
		Ascending: &descending,
		Limit:     5,
	})
	if err != nil {
		t.Fatalf("QueryBy returned error: %v", err)
	}
	if len(results) != 1 || results[0] != record {
		t.Errorf("QueryBy returned %#v, want one matching record", results)
	}

	results, err = client.Scan(context.Background(), FilterData{
		FilterQuery:  "value = ?",
		FilterValues: []any{"saved"},
	})
	if err != nil {
		t.Fatalf("Scan returned error: %v", err)
	}
	if len(results) != 1 || results[0] != record {
		t.Errorf("Scan returned %#v, want one matching record", results)
	}

	deleted, err := client.Delete(context.Background(), record.ID)
	if err != nil {
		t.Fatalf("Delete returned error: %v", err)
	}
	if deleted != record {
		t.Errorf("Delete returned old value %#v, want %#v", deleted, record)
	}
}

func TestCreateDynamoTableCreatesMissingTable(t *testing.T) {
	var createRequests int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		request := readDynamoRequest(t, r)
		switch dynamoAction(r) {
		case "DescribeTable":
			w.Header().Set("X-Amzn-Errortype", "ResourceNotFoundException")
			w.WriteHeader(http.StatusBadRequest)
			io.WriteString(w, `{"__type":"com.amazonaws.dynamodb.v20120810#ResourceNotFoundException","message":"table not found"}`)
		case "CreateTable":
			createRequests++
			if request["TableName"] != "records" {
				t.Errorf("unexpected table name: %v", request["TableName"])
			}
			if request["BillingMode"] != "PAY_PER_REQUEST" {
				t.Errorf("expected on-demand billing, got %v", request["BillingMode"])
			}
			io.WriteString(w, `{}`)
		default:
			t.Errorf("unexpected DynamoDB action: %s", dynamoAction(r))
			http.Error(w, "unexpected operation", http.StatusBadRequest)
		}
	}))
	defer server.Close()

	table, err := CreateDynamoTable[testRecord](context.Background(), "records", newTestDB(server.URL))
	if err != nil {
		t.Fatalf("CreateDynamoTable returned error: %v", err)
	}
	if table.table.Name() != "records" {
		t.Errorf("created handle has table name %q, want records", table.table.Name())
	}
	if createRequests != 1 {
		t.Errorf("expected one CreateTable request, got %d", createRequests)
	}
}

func TestCreateDynamoTableDoesNotCreateActiveTable(t *testing.T) {
	var createRequests int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		readDynamoRequest(t, r)
		switch dynamoAction(r) {
		case "DescribeTable":
			io.WriteString(w, `{"Table":{"TableName":"records","TableStatus":"ACTIVE"}}`)
		case "CreateTable":
			createRequests++
			http.Error(w, "should not create an existing table", http.StatusInternalServerError)
		default:
			t.Errorf("unexpected DynamoDB action: %s", dynamoAction(r))
			http.Error(w, "unexpected operation", http.StatusBadRequest)
		}
	}))
	defer server.Close()

	table, err := CreateDynamoTable[testRecord](context.Background(), "records", newTestDB(server.URL))
	if err != nil {
		t.Fatalf("CreateDynamoTable returned error: %v", err)
	}
	if table.table.Name() != "records" {
		t.Errorf("existing table handle has table name %q, want records", table.table.Name())
	}
	if createRequests != 0 {
		t.Errorf("expected no CreateTable request for an active table, got %d", createRequests)
	}
}

func TestCreateDynamoTableReturnsUnexpectedDescribeError(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		readDynamoRequest(t, r)
		w.Header().Set("X-Amzn-Errortype", "InternalServerError")
		w.WriteHeader(http.StatusInternalServerError)
		io.WriteString(w, `{"__type":"com.amazonaws.dynamodb.v20120810#InternalServerError","message":"service unavailable"}`)
	}))
	defer server.Close()

	_, err := CreateDynamoTable[testRecord](context.Background(), "records", newTestDB(server.URL))
	if err == nil || !strings.Contains(err.Error(), "InternalServerError") {
		t.Fatalf("expected InternalServerError, got %v", err)
	}
}

func TestDynamoOperationHonorsCanceledContext(t *testing.T) {
	requestReceived := make(chan struct{}, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requestReceived <- struct{}{}
		io.WriteString(w, `{}`)
	}))
	defer server.Close()

	table := &Dynamo[testRecord]{table: newTestDB(server.URL).Table("records")}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err := table.Get(ctx, "record-1")
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Get error = %v, want context.Canceled", err)
	}
	select {
	case <-requestReceived:
		t.Fatal("canceled operation unexpectedly reached DynamoDB")
	default:
	}
}

func TestQueryByRejectsUnsupportedRangeOperator(t *testing.T) {
	table := &Dynamo[testRecord]{table: newTestDB("http://127.0.0.1:1").Table("records")}
	_, err := table.QueryBy(context.Background(), QueryOptions{
		KeyName:  "id",
		KeyValue: "record-1",
		Range: &RangeData{
			RangeName: "sort",
		},
	})
	if err == nil || err.Error() != "dynamo: unsupported range operator" {
		t.Fatalf("QueryBy error = %v, want unsupported range operator", err)
	}
}

func rangeDataPtr(data RangeData) *RangeData {
	return &data
}

func newTestDB(endpoint string) *dynamo.DB {
	return dynamo.New(aws.Config{
		Region:      "us-east-1",
		Credentials: credentials.NewStaticCredentialsProvider("test", "test", ""),
		EndpointResolverWithOptions: aws.EndpointResolverWithOptionsFunc(
			func(_, region string, _ ...interface{}) (aws.Endpoint, error) {
				return aws.Endpoint{URL: endpoint, SigningRegion: region}, nil
			},
		),
	})
}

func dynamoAction(r *http.Request) string {
	_, action, _ := strings.Cut(r.Header.Get("X-Amz-Target"), ".")
	return action
}

func readDynamoRequest(t *testing.T, r *http.Request) map[string]any {
	t.Helper()
	body, err := io.ReadAll(r.Body)
	if err != nil {
		t.Fatalf("read request body: %v", err)
	}
	var request map[string]any
	if err := json.Unmarshal(body, &request); err != nil {
		t.Fatalf("decode request body %q: %v", body, err)
	}
	return request
}
