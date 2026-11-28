package queue

import (
	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/aws/session"
	"github.com/aws/aws-sdk-go/service/sqs"
)

type sqsClientV1 struct {
	client *sqs.SQS
}

func NewSQSClientV1(sess *session.Session, cfg *aws.Config) SQSClient {
	return &sqsClientV1{
		client: sqs.New(sess, cfg),
	}
}

func (c *sqsClientV1) SendMessage(queueURL string, body string) error {
	_, err := c.client.SendMessage(&sqs.SendMessageInput{
		QueueUrl:    aws.String(queueURL),
		MessageBody: aws.String(body),
	})

	return err
}

func (c *sqsClientV1) ReceiveMessage(
	queueURL string,
	visibilityTimeout int64,
	waitTimeSeconds int64,
) ([]SQSMessage, error) {
	output, err := c.client.ReceiveMessage(&sqs.ReceiveMessageInput{
		QueueUrl:          aws.String(queueURL),
		VisibilityTimeout: aws.Int64(visibilityTimeout),
		WaitTimeSeconds:   aws.Int64(waitTimeSeconds),
	})

	if err != nil {
		return nil, err
	}

	messages := make([]SQSMessage, 0, len(output.Messages))

	for _, msg := range output.Messages {
		messages = append(messages, SQSMessage{
			Body:          aws.StringValue(msg.Body),
			ReceiptHandle: aws.StringValue(msg.ReceiptHandle),
		})
	}

	return messages, nil
}

func (c *sqsClientV1) DeleteMessage(
	queueURL string,
	receiptHandle string,
) error {
	_, err := c.client.DeleteMessage(&sqs.DeleteMessageInput{
		QueueUrl:      aws.String(queueURL),
		ReceiptHandle: aws.String(receiptHandle),
	})

	return err
}

func (c *sqsClientV1) ListQueues() ([]string, error) {
	output, err := c.client.ListQueues(&sqs.ListQueuesInput{})
	if err != nil {
		return nil, err
	}

	queueURLs := make([]string, 0, len(output.QueueUrls))

	for _, url := range output.QueueUrls {
		queueURLs = append(queueURLs, aws.StringValue(url))
	}

	return queueURLs, nil
}

func (c *sqsClientV1) CreateQueue(
	queueName string,
	attributes map[string]string,
) (string, error) {
	awsAttributes := make(map[string]*string, len(attributes))

	for key, value := range attributes {
		awsAttributes[key] = aws.String(value)
	}

	output, err := c.client.CreateQueue(&sqs.CreateQueueInput{
		QueueName:  aws.String(queueName),
		Attributes: awsAttributes,
	})

	if err != nil {
		return "", err
	}

	return aws.StringValue(output.QueueUrl), nil
}
