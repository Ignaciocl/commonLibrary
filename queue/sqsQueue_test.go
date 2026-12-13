package queue

import (
	"encoding/json"
	"errors"
	"testing"
)

type testMessage struct {
	Value string `json:"value"`
}

func (m testMessage) IsZero() bool {
	return m.Value == ""
}

type mockSQS struct {
	sendMessageFunc    func(string, string) error
	receiveMessageFunc func(string, int64, int64) ([]SQSMessage, error)
	deleteMessageFunc  func(string, string) error
	listQueuesFunc     func() ([]string, error)
	createQueueFunc    func(string, map[string]string) (string, error)
}

func (m *mockSQS) SendMessage(queueURL, body string) error {
	return m.sendMessageFunc(queueURL, body)
}

func (m *mockSQS) ReceiveMessage(queueURL string, visibilityTimeout, waitTimeSeconds int64) ([]SQSMessage, error) {
	return m.receiveMessageFunc(queueURL, visibilityTimeout, waitTimeSeconds)
}

func (m *mockSQS) DeleteMessage(queueURL, receiptHandle string) error {
	return m.deleteMessageFunc(queueURL, receiptHandle)
}

func (m *mockSQS) ListQueues() ([]string, error) {
	return m.listQueuesFunc()
}

func (m *mockSQS) CreateQueue(queueName string, attributes map[string]string) (string, error) {
	return m.createQueueFunc(queueName, attributes)
}

func newTestQueue(client *mockSQS) *sqsQueue[testMessage] {
	return &sqsQueue[testMessage]{
		queueUrl:      "test-queue-url",
		svc:           client,
		multiReceiver: make([]chan testMessage, 0),
		sem:           make(chan struct{}, 1),
	}
}

// receiving returns a receiveMessageFunc that hands out a single message.
func receiving(body string) func(string, int64, int64) ([]SQSMessage, error) {
	return func(string, int64, int64) ([]SQSMessage, error) {
		return []SQSMessage{{Body: body, ReceiptHandle: "receipt-123"}}, nil
	}
}

func TestSendMessage(t *testing.T) {
	t.Run("sends the JSON-encoded message to the queue URL", func(t *testing.T) {
		client := &mockSQS{
			sendMessageFunc: func(queueURL, body string) error {
				if queueURL != "test-queue-url" {
					t.Errorf("unexpected queue URL: %s", queueURL)
				}
				if body != `{"value":"hello"}` {
					t.Errorf("unexpected body: %s", body)
				}
				return nil
			},
		}

		if err := newTestQueue(client).SendMessage(testMessage{Value: "hello"}); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("returns the client error", func(t *testing.T) {
		expectedErr := errors.New("send failed")
		client := &mockSQS{
			sendMessageFunc: func(string, string) error { return expectedErr },
		}

		err := newTestQueue(client).SendMessage(testMessage{Value: "hello"})

		if !errors.Is(err, expectedErr) {
			t.Fatalf("expected %v, got %v", expectedErr, err)
		}
	})
}

func TestReceiveMessage(t *testing.T) {
	t.Run("returns the decoded message and deletes it", func(t *testing.T) {
		deleted := false
		client := &mockSQS{
			receiveMessageFunc: func(queueURL string, visibilityTimeout, waitTimeSeconds int64) ([]SQSMessage, error) {
				if queueURL != "test-queue-url" {
					t.Errorf("unexpected queue URL: %s", queueURL)
				}
				if visibilityTimeout != 10 || waitTimeSeconds != 10 {
					t.Errorf("unexpected receive configuration: %d, %d", visibilityTimeout, waitTimeSeconds)
				}
				return []SQSMessage{{Body: `{"value":"hello"}`, ReceiptHandle: "receipt-123"}}, nil
			},
			deleteMessageFunc: func(queueURL, receiptHandle string) error {
				deleted = true
				if queueURL != "test-queue-url" || receiptHandle != "receipt-123" {
					t.Errorf("unexpected delete of %s / %s", queueURL, receiptHandle)
				}
				return nil
			},
		}

		got, err := newTestQueue(client).ReceiveMessage()

		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if got.Value != "hello" {
			t.Errorf("expected hello, got %s", got.Value)
		}
		if !deleted {
			t.Error("expected the message to be deleted")
		}
	})

	t.Run("returns a zero value when the queue is empty", func(t *testing.T) {
		client := &mockSQS{
			receiveMessageFunc: func(string, int64, int64) ([]SQSMessage, error) { return nil, nil },
		}

		got, err := newTestQueue(client).ReceiveMessage()

		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !got.IsZero() {
			t.Errorf("expected zero value, got %+v", got)
		}
	})

	t.Run("returns the receive error", func(t *testing.T) {
		expectedErr := errors.New("receive failed")
		client := &mockSQS{
			receiveMessageFunc: func(string, int64, int64) ([]SQSMessage, error) { return nil, expectedErr },
		}

		_, err := newTestQueue(client).ReceiveMessage()

		if !errors.Is(err, expectedErr) {
			t.Fatalf("expected %v, got %v", expectedErr, err)
		}
	})

	t.Run("deletes invalid JSON and returns the unmarshal error", func(t *testing.T) {
		deleted := false
		client := &mockSQS{
			receiveMessageFunc: receiving("invalid-json"),
			deleteMessageFunc: func(_, receiptHandle string) error {
				deleted = true
				if receiptHandle != "receipt-123" {
					t.Errorf("unexpected receipt handle: %s", receiptHandle)
				}
				return nil
			},
		}

		_, err := newTestQueue(client).ReceiveMessage()

		var syntaxErr *json.SyntaxError
		if !errors.As(err, &syntaxErr) {
			t.Fatalf("expected a JSON syntax error, got %v", err)
		}
		if !deleted {
			t.Error("expected invalid message to be deleted")
		}
	})

	t.Run("returns the delete error", func(t *testing.T) {
		expectedErr := errors.New("delete failed")
		client := &mockSQS{
			receiveMessageFunc: receiving(`{"value":"hello"}`),
			deleteMessageFunc:  func(string, string) error { return expectedErr },
		}

		_, err := newTestQueue(client).ReceiveMessage()

		if !errors.Is(err, expectedErr) {
			t.Fatalf("expected %v, got %v", expectedErr, err)
		}
	})
}

func TestCreateQueue(t *testing.T) {
	t.Run("reuses an existing queue", func(t *testing.T) {
		client := &mockSQS{
			listQueuesFunc: func() ([]string, error) {
				return []string{"https://sqs.example.com/existing-queue"}, nil
			},
			createQueueFunc: func(string, map[string]string) (string, error) {
				t.Fatal("CreateQueue should not be called")
				return "", nil
			},
		}

		q, err := CreateQueue[testMessage](client, "existing-queue")

		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if url := q.(*sqsQueue[testMessage]).queueUrl; url != "https://sqs.example.com/existing-queue" {
			t.Errorf("unexpected queue URL: %s", url)
		}
	})

	t.Run("creates a missing queue with one-day retention", func(t *testing.T) {
		client := &mockSQS{
			listQueuesFunc: func() ([]string, error) { return nil, nil },
			createQueueFunc: func(name string, attributes map[string]string) (string, error) {
				if name != "new-queue" {
					t.Errorf("unexpected queue name: %s", name)
				}
				if attributes["MessageRetentionPeriod"] != "86400" {
					t.Errorf("unexpected retention period: %s", attributes["MessageRetentionPeriod"])
				}
				return "https://sqs.example.com/new-queue", nil
			},
		}

		q, err := CreateQueue[testMessage](client, "new-queue")

		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if url := q.(*sqsQueue[testMessage]).queueUrl; url != "https://sqs.example.com/new-queue" {
			t.Errorf("unexpected queue URL: %s", url)
		}
	})

	t.Run("returns the list error", func(t *testing.T) {
		expectedErr := errors.New("list failed")
		client := &mockSQS{
			listQueuesFunc: func() ([]string, error) { return nil, expectedErr },
		}

		_, err := CreateQueue[testMessage](client, "test-queue")

		if !errors.Is(err, expectedErr) {
			t.Fatalf("expected %v, got %v", expectedErr, err)
		}
	})

	t.Run("returns the create error", func(t *testing.T) {
		expectedErr := errors.New("create failed")
		client := &mockSQS{
			listQueuesFunc:  func() ([]string, error) { return nil, nil },
			createQueueFunc: func(string, map[string]string) (string, error) { return "", expectedErr },
		}

		_, err := CreateQueue[testMessage](client, "test-queue")

		if !errors.Is(err, expectedErr) {
			t.Fatalf("expected %v, got %v", expectedErr, err)
		}
	})
}
