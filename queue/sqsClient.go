package queue

type SQSClient interface {
	SendMessage(queueURL string, body string) error
	ReceiveMessage(queueURL string, visibilityTimeout int64, waitTimeSeconds int64) ([]SQSMessage, error)
	DeleteMessage(queueURL string, receiptHandle string) error
	ListQueues() ([]string, error)
	CreateQueue(queueName string, attributes map[string]string) (string, error)
}

type SQSMessage struct {
	Body          string
	ReceiptHandle string
}
