package queue

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
)

const testQueueURL = "https://sqs.example.test/123/queue"

// newFakeSQSClient starts an SQS endpoint that expects exactly the given
// action, passes its decoded request to check, and replies with response.
func newFakeSQSClient(t *testing.T, wantAction string, check func(values map[string]any), response string) SQSClient {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, action, _ := strings.Cut(r.Header.Get("X-Amz-Target"), ".")
		if action != wantAction {
			t.Errorf("unexpected SQS action %q, want %q", action, wantAction)
			http.Error(w, "unexpected SQS action", http.StatusBadRequest)
			return
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read request body: %v", err)
			return
		}
		var values map[string]any
		if err := json.Unmarshal(body, &values); err != nil {
			t.Errorf("parse request body %q: %v", body, err)
			return
		}
		check(values)
		io.WriteString(w, response)
	}))
	t.Cleanup(server.Close)
	return newSQSClientFor(server.URL)
}

func newSQSClientFor(url string) SQSClient {
	return NewSQSClientV2(aws.Config{
		Region:       "us-east-1",
		Credentials:  credentials.NewStaticCredentialsProvider("test", "test", ""),
		BaseEndpoint: aws.String(url),
	})
}

func TestSQSClientV2(t *testing.T) {
	t.Run("SendMessage posts the body to the queue URL", func(t *testing.T) {
		client := newFakeSQSClient(t, "SendMessage", func(values map[string]any) {
			assertRequestValue(t, values, "QueueUrl", testQueueURL)
			assertRequestValue(t, values, "MessageBody", `{"value":"hello"}`)
		}, `{}`)

		if err := client.SendMessage(testQueueURL, `{"value":"hello"}`); err != nil {
			t.Fatalf("SendMessage returned error: %v", err)
		}
	})

	t.Run("ReceiveMessage passes timeouts and maps messages", func(t *testing.T) {
		client := newFakeSQSClient(t, "ReceiveMessage", func(values map[string]any) {
			assertRequestValue(t, values, "QueueUrl", testQueueURL)
			assertRequestValue(t, values, "VisibilityTimeout", "17")
			assertRequestValue(t, values, "WaitTimeSeconds", "4")
		}, `{"Messages":[{"Body":"hello","ReceiptHandle":"receipt-123"}]}`)

		messages, err := client.ReceiveMessage(testQueueURL, 17, 4)

		if err != nil {
			t.Fatalf("ReceiveMessage returned error: %v", err)
		}
		if len(messages) != 1 || messages[0] != (SQSMessage{Body: "hello", ReceiptHandle: "receipt-123"}) {
			t.Errorf("unexpected received messages: %#v", messages)
		}
	})

	t.Run("DeleteMessage sends the receipt handle", func(t *testing.T) {
		client := newFakeSQSClient(t, "DeleteMessage", func(values map[string]any) {
			assertRequestValue(t, values, "QueueUrl", testQueueURL)
			assertRequestValue(t, values, "ReceiptHandle", "receipt-123")
		}, `{}`)

		if err := client.DeleteMessage(testQueueURL, "receipt-123"); err != nil {
			t.Fatalf("DeleteMessage returned error: %v", err)
		}
	})

	t.Run("ListQueues returns the queue URLs", func(t *testing.T) {
		client := newFakeSQSClient(t, "ListQueues", func(map[string]any) {},
			`{"QueueUrls":["`+testQueueURL+`"]}`)

		queueURLs, err := client.ListQueues()

		if err != nil {
			t.Fatalf("ListQueues returned error: %v", err)
		}
		if len(queueURLs) != 1 || queueURLs[0] != testQueueURL {
			t.Errorf("unexpected queue URLs: %#v", queueURLs)
		}
	})

	t.Run("CreateQueue sends name and attributes and returns the URL", func(t *testing.T) {
		client := newFakeSQSClient(t, "CreateQueue", func(values map[string]any) {
			assertRequestValue(t, values, "QueueName", "new-queue")
			attributes, ok := values["Attributes"].(map[string]any)
			if !ok || attributes["MessageRetentionPeriod"] != "86400" {
				t.Errorf("unexpected queue attributes: %#v", values["Attributes"])
			}
		}, `{"QueueUrl":"https://sqs.example.test/123/new-queue"}`)

		queueURL, err := client.CreateQueue("new-queue", map[string]string{"MessageRetentionPeriod": "86400"})

		if err != nil {
			t.Fatalf("CreateQueue returned error: %v", err)
		}
		if queueURL != "https://sqs.example.test/123/new-queue" {
			t.Errorf("unexpected created queue URL: %s", queueURL)
		}
	})

	t.Run("propagates service errors", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("X-Amzn-Errortype", "InvalidAddress")
			w.WriteHeader(http.StatusBadRequest)
			io.WriteString(w, `{"message":"invalid queue"}`)
		}))
		t.Cleanup(server.Close)

		err := newSQSClientFor(server.URL).SendMessage("invalid-queue-url", "message")

		if err == nil || !strings.Contains(err.Error(), "InvalidAddress") {
			t.Fatalf("expected InvalidAddress error, got %v", err)
		}
	})
}

func assertRequestValue(t *testing.T, values map[string]any, key, expected string) {
	t.Helper()
	if got := fmt.Sprint(values[key]); got != expected {
		t.Errorf("unexpected %s: got %q, want %q", key, got, expected)
	}
}
