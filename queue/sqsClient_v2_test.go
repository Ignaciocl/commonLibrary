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

func TestSQSClientV2Operations(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			t.Errorf("unexpected method: %s", r.Method)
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

		target := r.Header.Get("X-Amz-Target")
		_, action, found := strings.Cut(target, ".")
		if !found {
			t.Errorf("unexpected SQS target: %q", target)
		}

		switch action {
		case "SendMessage":
			assertRequestValue(t, values, "QueueUrl", "https://sqs.example.test/123/queue")
			assertRequestValue(t, values, "MessageBody", `{"value":"hello"}`)
			io.WriteString(w, `{}`)
		case "ReceiveMessage":
			assertRequestValue(t, values, "QueueUrl", "https://sqs.example.test/123/queue")
			assertRequestValue(t, values, "VisibilityTimeout", "17")
			assertRequestValue(t, values, "WaitTimeSeconds", "4")
			io.WriteString(w, `{"Messages":[{"Body":"hello","ReceiptHandle":"receipt-123"}]}`)
		case "DeleteMessage":
			assertRequestValue(t, values, "QueueUrl", "https://sqs.example.test/123/queue")
			assertRequestValue(t, values, "ReceiptHandle", "receipt-123")
			io.WriteString(w, `{}`)
		case "ListQueues":
			io.WriteString(w, `{"QueueUrls":["https://sqs.example.test/123/queue"]}`)
		case "CreateQueue":
			assertRequestValue(t, values, "QueueName", "new-queue")
			attributes, ok := values["Attributes"].(map[string]any)
			if !ok || attributes["MessageRetentionPeriod"] != "86400" {
				t.Errorf("unexpected queue attributes: %#v", values["Attributes"])
			}
			io.WriteString(w, `{"QueueUrl":"https://sqs.example.test/123/new-queue"}`)
		default:
			t.Errorf("unexpected SQS action: %q", action)
			http.Error(w, "unexpected SQS action", http.StatusBadRequest)
		}
	}))
	defer server.Close()

	client := NewSQSClientV2(aws.Config{
		Region:      "us-east-1",
		Credentials: credentials.NewStaticCredentialsProvider("test", "test", ""),
		EndpointResolverWithOptions: aws.EndpointResolverWithOptionsFunc(
			func(service, region string, _ ...interface{}) (aws.Endpoint, error) {
				if service != "SQS" {
					t.Errorf("unexpected service: %s", service)
				}
				return aws.Endpoint{URL: server.URL, SigningRegion: region}, nil
			},
		),
	})

	if err := client.SendMessage("https://sqs.example.test/123/queue", `{"value":"hello"}`); err != nil {
		t.Fatalf("SendMessage returned error: %v", err)
	}

	messages, err := client.ReceiveMessage("https://sqs.example.test/123/queue", 17, 4)
	if err != nil {
		t.Fatalf("ReceiveMessage returned error: %v", err)
	}
	if len(messages) != 1 || messages[0] != (SQSMessage{Body: "hello", ReceiptHandle: "receipt-123"}) {
		t.Errorf("unexpected received messages: %#v", messages)
	}

	if err := client.DeleteMessage("https://sqs.example.test/123/queue", "receipt-123"); err != nil {
		t.Fatalf("DeleteMessage returned error: %v", err)
	}

	queueURLs, err := client.ListQueues()
	if err != nil {
		t.Fatalf("ListQueues returned error: %v", err)
	}
	if len(queueURLs) != 1 || queueURLs[0] != "https://sqs.example.test/123/queue" {
		t.Errorf("unexpected queue URLs: %#v", queueURLs)
	}

	queueURL, err := client.CreateQueue("new-queue", map[string]string{
		"MessageRetentionPeriod": "86400",
	})
	if err != nil {
		t.Fatalf("CreateQueue returned error: %v", err)
	}
	if queueURL != "https://sqs.example.test/123/new-queue" {
		t.Errorf("unexpected created queue URL: %s", queueURL)
	}
}

func TestSQSClientV2PropagatesServiceErrors(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("X-Amzn-Errortype", "InvalidAddress")
		w.WriteHeader(http.StatusBadRequest)
		io.WriteString(w, `{"message":"invalid queue"}`)
	}))
	defer server.Close()

	client := NewSQSClientV2(aws.Config{
		Region:      "us-east-1",
		Credentials: credentials.NewStaticCredentialsProvider("test", "test", ""),
		EndpointResolverWithOptions: aws.EndpointResolverWithOptionsFunc(
			func(_, region string, _ ...interface{}) (aws.Endpoint, error) {
				return aws.Endpoint{URL: server.URL, SigningRegion: region}, nil
			},
		),
	})

	err := client.SendMessage("invalid-queue-url", "message")
	if err == nil || !strings.Contains(err.Error(), "InvalidAddress") {
		t.Fatalf("expected InvalidAddress error, got %v", err)
	}
}

func assertRequestValue(t *testing.T, values map[string]any, key, expected string) {
	t.Helper()
	if got := fmt.Sprint(values[key]); got != expected {
		t.Errorf("unexpected %s: got %q, want %q", key, got, expected)
	}
}
