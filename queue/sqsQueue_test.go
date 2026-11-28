package queue

import (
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

func TestSendMessage(t *testing.T) {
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

	q := newTestQueue(client)

	if err := q.SendMessage(testMessage{Value: "hello"}); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestSendMessageError(t *testing.T) {
	expectedErr := errors.New("send failed")

	client := &mockSQS{
		sendMessageFunc: func(queueURL, body string) error {
			return expectedErr
		},
	}

	q := newTestQueue(client)

	err := q.SendMessage(testMessage{Value: "hello"})

	if !errors.Is(err, expectedErr) {
		t.Fatalf("expected %v, got %v", expectedErr, err)
	}
}

func TestReceiveMessage(t *testing.T) {
	client := &mockSQS{
		receiveMessageFunc: func(queueURL string, visibilityTimeout, waitTimeSeconds int64) ([]SQSMessage, error) {
			if queueURL != "test-queue-url" {
				t.Errorf("unexpected queue URL")
			}

			if visibilityTimeout != 10 || waitTimeSeconds != 10 {
				t.Errorf("unexpected receive configuration")
			}

			return []SQSMessage{
				{
					Body:          `{"value":"hello"}`,
					ReceiptHandle: "receipt-123",
				},
			}, nil
		},
	}

	q := newTestQueue(client)

	got, err := q.ReceiveMessage()

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if got.Value != "hello" {
		t.Errorf("expected hello, got %s", got.Value)
	}
}

func TestReceiveMessageEmptyQueue(t *testing.T) {
	client := &mockSQS{
		receiveMessageFunc: func(string, int64, int64) ([]SQSMessage, error) {
			return nil, nil
		},
	}

	q := newTestQueue(client)

	got, err := q.ReceiveMessage()

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if !got.IsZero() {
		t.Errorf("expected zero value, got %+v", got)
	}
}

func TestReceiveMessageError(t *testing.T) {
	expectedErr := errors.New("receive failed")

	client := &mockSQS{
		receiveMessageFunc: func(string, int64, int64) ([]SQSMessage, error) {
			return nil, expectedErr
		},
	}

	q := newTestQueue(client)

	_, err := q.ReceiveMessage()

	if !errors.Is(err, expectedErr) {
		t.Fatalf("expected %v, got %v", expectedErr, err)
	}
}

func TestReceiveMessageInvalidJSONDeletesMessage(t *testing.T) {
	deleted := false

	client := &mockSQS{
		receiveMessageFunc: func(string, int64, int64) ([]SQSMessage, error) {
			return []SQSMessage{
				{
					Body:          "invalid-json",
					ReceiptHandle: "receipt-123",
				},
			}, nil
		},
		deleteMessageFunc: func(queueURL, receiptHandle string) error {
			deleted = true

			if receiptHandle != "receipt-123" {
				t.Errorf("unexpected receipt handle")
			}

			return nil
		},
	}

	q := newTestQueue(client)

	_, err := q.ReceiveMessage()

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if !deleted {
		t.Error("expected invalid message to be deleted")
	}
}

func TestReceiveMessageDeleteError(t *testing.T) {
	expectedErr := errors.New("delete failed")

	client := &mockSQS{
		receiveMessageFunc: func(string, int64, int64) ([]SQSMessage, error) {
			return []SQSMessage{
				{Body: "invalid-json", ReceiptHandle: "receipt-123"},
			}, nil
		},
		deleteMessageFunc: func(string, string) error {
			return expectedErr
		},
	}

	q := newTestQueue(client)

	_, err := q.ReceiveMessage()

	if !errors.Is(err, expectedErr) {
		t.Fatalf("expected %v, got %v", expectedErr, err)
	}
}

func TestCreateQueueExistingQueue(t *testing.T) {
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

	if q.(*sqsQueue[testMessage]).queueUrl != "https://sqs.example.com/existing-queue" {
		t.Error("unexpected queue URL")
	}
}

func TestCreateQueueNewQueue(t *testing.T) {
	client := &mockSQS{
		listQueuesFunc: func() ([]string, error) {
			return nil, nil
		},
		createQueueFunc: func(name string, attributes map[string]string) (string, error) {
			if name != "new-queue" {
				t.Errorf("unexpected queue name: %s", name)
			}

			if attributes["MessageRetentionPeriod"] != "86400" {
				t.Error("unexpected retention period")
			}

			return "https://sqs.example.com/new-queue", nil
		},
	}

	q, err := CreateQueue[testMessage](client, "new-queue")

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if q.(*sqsQueue[testMessage]).queueUrl != "https://sqs.example.com/new-queue" {
		t.Error("unexpected queue URL")
	}
}

func TestCreateQueueListError(t *testing.T) {
	expectedErr := errors.New("list failed")

	client := &mockSQS{
		listQueuesFunc: func() ([]string, error) {
			return nil, expectedErr
		},
	}

	_, err := CreateQueue[testMessage](client, "test-queue")

	if !errors.Is(err, expectedErr) {
		t.Fatalf("expected %v, got %v", expectedErr, err)
	}
}

func TestCreateQueueCreateError(t *testing.T) {
	expectedErr := errors.New("create failed")

	client := &mockSQS{
		listQueuesFunc: func() ([]string, error) {
			return nil, nil
		},
		createQueueFunc: func(string, map[string]string) (string, error) {
			return "", expectedErr
		},
	}

	_, err := CreateQueue[testMessage](client, "test-queue")

	if !errors.Is(err, expectedErr) {
		t.Fatalf("expected %v, got %v", expectedErr, err)
	}
}
