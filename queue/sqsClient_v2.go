package queue

import (
	"context"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
)

type sqsClientV2 struct {
	client *sqs.Client
}

func NewSQSClientV2(cfg aws.Config) SQSClient {
	return &sqsClientV2{
		client: sqs.NewFromConfig(cfg),
	}
}

func (c *sqsClientV2) SendMessage(queueURL string, body string) error {
	_, err := c.client.SendMessage(context.Background(), &sqs.SendMessageInput{
		QueueUrl:    aws.String(queueURL),
		MessageBody: aws.String(body),
	})

	return err
}

func (c *sqsClientV2) ReceiveMessage(
	queueURL string,
	visibilityTimeout int64,
	waitTimeSeconds int64,
) ([]SQSMessage, error) {
	output, err := c.client.ReceiveMessage(context.Background(), &sqs.ReceiveMessageInput{
		QueueUrl:          aws.String(queueURL),
		VisibilityTimeout: int32(visibilityTimeout),
		WaitTimeSeconds:   int32(waitTimeSeconds),
	})
	if err != nil {
		return nil, err
	}

	messages := make([]SQSMessage, 0, len(output.Messages))

	for _, msg := range output.Messages {
		messages = append(messages, SQSMessage{
			Body:          aws.ToString(msg.Body),
			ReceiptHandle: aws.ToString(msg.ReceiptHandle),
		})
	}

	return messages, nil
}

func (c *sqsClientV2) DeleteMessage(queueURL string, receiptHandle string) error {
	_, err := c.client.DeleteMessage(context.Background(), &sqs.DeleteMessageInput{
		QueueUrl:      aws.String(queueURL),
		ReceiptHandle: aws.String(receiptHandle),
	})

	return err
}

func (c *sqsClientV2) ListQueues() ([]string, error) {
	output, err := c.client.ListQueues(context.Background(), &sqs.ListQueuesInput{})
	if err != nil {
		return nil, err
	}

	queueURLs := make([]string, 0, len(output.QueueUrls))

	for _, url := range output.QueueUrls {
		queueURLs = append(queueURLs, url)
	}

	return queueURLs, nil
}

func (c *sqsClientV2) CreateQueue(
	queueName string,
	attributes map[string]string,
) (string, error) {
	awsAttributes := make(map[string]string, len(attributes))

	for key, value := range attributes {
		awsAttributes[key] = value
	}

	output, err := c.client.CreateQueue(context.Background(), &sqs.CreateQueueInput{
		QueueName:  aws.String(queueName),
		Attributes: awsAttributes,
	})
	if err != nil {
		return "", err
	}

	return aws.ToString(output.QueueUrl), nil
}
