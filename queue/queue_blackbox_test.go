package queue_test

import (
	"sync"
	"testing"
	"time"

	"github.com/Ignaciocl/commonLibrary/queue"
)

type event struct {
	Value string `json:"value"`
}

func (e event) IsZero() bool { return e.Value == "" }

// fakeSQS is an in-memory SQSClient. Messages pushed via enqueue are handed
// out one per ReceiveMessage call; an empty queue sleeps briefly so polling
// goroutines don't spin.
type fakeSQS struct {
	mu     sync.Mutex
	queues []string
	sent   map[string][]string
	ready  []queue.SQSMessage
}

func (f *fakeSQS) SendMessage(url, body string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.sent == nil {
		f.sent = map[string][]string{}
	}
	f.sent[url] = append(f.sent[url], body)
	return nil
}

func (f *fakeSQS) ReceiveMessage(string, int64, int64) ([]queue.SQSMessage, error) {
	f.mu.Lock()
	if len(f.ready) == 0 {
		f.mu.Unlock()
		time.Sleep(5 * time.Millisecond)
		return nil, nil
	}
	m := f.ready[0]
	f.ready = f.ready[1:]
	f.mu.Unlock()
	return []queue.SQSMessage{m}, nil
}

func (f *fakeSQS) DeleteMessage(string, string) error { return nil }

func (f *fakeSQS) ListQueues() ([]string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.queues...), nil
}

func (f *fakeSQS) CreateQueue(name string, _ map[string]string) (string, error) {
	url := "https://sqs.test/000/" + name
	f.mu.Lock()
	defer f.mu.Unlock()
	f.queues = append(f.queues, url)
	return url, nil
}

func (f *fakeSQS) enqueue(body string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.ready = append(f.ready, queue.SQSMessage{Body: body, ReceiptHandle: "rh"})
}

// CreateQueue must reuse an existing queue instead of creating a new one, and
// SendMessage must publish the JSON-encoded payload to that queue's URL.
func TestCreateQueueReusesExistingQueueForSend(t *testing.T) {
	existing := "https://sqs.test/000/orders"
	client := &fakeSQS{queues: []string{existing}}

	q, err := queue.CreateQueue[event](client, "orders")
	if err != nil {
		t.Fatalf("CreateQueue: %v", err)
	}
	if err := q.SendMessage(event{Value: "paid"}); err != nil {
		t.Fatalf("SendMessage: %v", err)
	}

	if len(client.queues) != 1 {
		t.Fatalf("expected no new queue to be created, queues = %v", client.queues)
	}
	if got := client.sent[existing]; len(got) != 1 || got[0] != `{"value":"paid"}` {
		t.Fatalf("sent to %s = %v, want one JSON message", existing, got)
	}
}

// Every channel returned by CreateReceiver/AddReceiver must observe each
// received message (fan-out semantics).
func TestAddReceiverBroadcastsToAllReceivers(t *testing.T) {
	client := &fakeSQS{}
	q, err := queue.CreateQueue[event](client, "events")
	if err != nil {
		t.Fatalf("CreateQueue: %v", err)
	}

	first := q.CreateReceiver()
	second := q.AddReceiver()
	client.enqueue(`{"value":"hello"}`) // only after both receivers are registered

	for name, ch := range map[string]<-chan event{"first": first, "second": second} {
		select {
		case got := <-ch:
			if got.Value != "hello" {
				t.Errorf("%s receiver got %+v, want hello", name, got)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("%s receiver did not get the message", name)
		}
	}
}
