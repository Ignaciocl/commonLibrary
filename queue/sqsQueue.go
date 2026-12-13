package queue

import (
	"encoding/json"
	"errors"
	"strings"

	log "github.com/sirupsen/logrus"
)

const HoldingElements = 10000

func (s *sqsQueue[T]) SendMessage(data T) error {
	d, err := json.Marshal(data)
	if err != nil {
		return err
	}

	return s.svc.SendMessage(s.queueUrl, string(d))
}

func (s *sqsQueue[T]) ReceiveMessage() (T, error) {
	var data T
	messages, err := s.svc.ReceiveMessage(s.queueUrl, 10, 10)
	if err != nil {
		return data, err
	}

	if len(messages) == 0 {
		return data, nil
	}

	msg := messages[0]

	err = json.Unmarshal([]byte(msg.Body), &data)
	otherError := s.svc.DeleteMessage(s.queueUrl, msg.ReceiptHandle)

	return data, errors.Join(err, otherError)
}

func (s *sqsQueue[T]) CreateReceiver() <-chan T {
	if s.onlyReceiver == nil {
		channel := make(chan T, HoldingElements)
		s.onlyReceiver = channel
		go func() {
			for {
				if d, err := s.ReceiveMessage(); err != nil {
					log.Errorf("Error while fetching message: %v", err)
				} else if !d.IsZero() {
					s.onlyReceiver <- d
					v := <-s.sem
					for _, c := range s.multiReceiver {
						c <- d
					}
					s.sem <- v
				}
			}
		}()
	}
	return s.onlyReceiver
}

func (s *sqsQueue[T]) AddReceiver() <-chan T {
	if s.onlyReceiver == nil {
		return s.CreateReceiver()
	}
	v := <-s.sem
	channel := make(chan T, HoldingElements)
	s.multiReceiver = append(s.multiReceiver, channel)
	s.sem <- v
	return channel
}

type sqsQueue[T CheckableZero] struct {
	onlyReceiver  chan T
	multiReceiver []chan T
	queueUrl      string
	svc           SQSClient
	sem           chan struct{}
}

func CreateQueue[T CheckableZero](
	client SQSClient,
	queueName string,
) (Queue[T], error) {
	var queueUrl string

	if queues, err := client.ListQueues(); err != nil {
		log.Errorf("error while looking for queues: %v", err)
		return nil, err
	} else {
		exists := false
		for _, q := range queues {
			exists = strings.HasSuffix(q, queueName)
			if exists {
				queueUrl = q
				break
			}
		}
		if !exists {
			if q, err := client.CreateQueue(queueName, map[string]string{
				"MessageRetentionPeriod": "86400",
			}); err != nil {
				log.Errorf("error while creating queue: %v", err)
				return nil, err
			} else {
				queueUrl = q
			}
		}
	}

	sem := make(chan struct{}, 1)
	sem <- struct{}{}

	queue := sqsQueue[T]{
		multiReceiver: make([]chan T, 0),
		queueUrl:      queueUrl,
		svc:           client,
		sem:           sem,
	}

	return &queue, nil
}
