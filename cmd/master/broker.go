package main

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"time"
	"unicode"

	amqp "github.com/rabbitmq/amqp091-go"
)

type queuedTaskRef struct {
	JobID  string `json:"jobId"`
	TaskID string `json:"taskId"`
}

type queuedTaskDelivery struct {
	queuedTaskRef
	ack  func() error
	nack func(requeue bool) error
}

func (d *queuedTaskDelivery) Ack() error {
	if d == nil || d.ack == nil {
		return nil
	}
	return d.ack()
}

func (d *queuedTaskDelivery) Nack(requeue bool) error {
	if d == nil || d.nack == nil {
		return nil
	}
	return d.nack(requeue)
}

type taskBroker interface {
	Name() string
	QueueBacked() bool
	EnqueueTask(jobID, taskID string) error
	DequeueTask(jobID string, timeout time.Duration) (*queuedTaskDelivery, error)
	Close() error
}

type memoryTaskBroker struct{}

func (memoryTaskBroker) Name() string { return "memory" }

func (memoryTaskBroker) QueueBacked() bool { return false }

func (memoryTaskBroker) EnqueueTask(_, _ string) error { return nil }

func (memoryTaskBroker) DequeueTask(_ string, _ time.Duration) (*queuedTaskDelivery, error) {
	return nil, nil
}

func (memoryTaskBroker) Close() error { return nil }

type rabbitMQTaskBroker struct {
	mu     sync.Mutex
	conn   *amqp.Connection
	ch     *amqp.Channel
	prefix string
}

func newRabbitMQTaskBroker(url, prefix string) (*rabbitMQTaskBroker, error) {
	conn, err := amqp.Dial(url)
	if err != nil {
		return nil, fmt.Errorf("connect rabbitmq: %w", err)
	}
	ch, err := conn.Channel()
	if err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("open rabbitmq channel: %w", err)
	}
	if strings.TrimSpace(prefix) == "" {
		prefix = "swarm_compute_tasks"
	}
	return &rabbitMQTaskBroker{conn: conn, ch: ch, prefix: prefix}, nil
}

func (b *rabbitMQTaskBroker) Name() string {
	return "rabbitmq"
}

func (b *rabbitMQTaskBroker) QueueBacked() bool {
	return true
}

func (b *rabbitMQTaskBroker) Close() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	var closeErr error
	if b.ch != nil {
		closeErr = b.ch.Close()
	}
	if b.conn != nil {
		if err := b.conn.Close(); closeErr == nil {
			closeErr = err
		}
	}
	return closeErr
}

func (b *rabbitMQTaskBroker) queueName(jobID string) string {
	safe := strings.Map(func(r rune) rune {
		if unicode.IsLetter(r) || unicode.IsDigit(r) || r == '-' || r == '_' || r == '.' {
			return r
		}
		return '_'
	}, jobID)
	return b.prefix + "." + safe
}

func (b *rabbitMQTaskBroker) declareQueueLocked(jobID string) (string, error) {
	name := b.queueName(jobID)
	_, err := b.ch.QueueDeclare(
		name,
		true,
		false,
		false,
		false,
		nil,
	)
	if err != nil {
		return "", fmt.Errorf("declare rabbitmq queue %s: %w", name, err)
	}
	return name, nil
}

func (b *rabbitMQTaskBroker) EnqueueTask(jobID, taskID string) error {
	payload, err := json.Marshal(queuedTaskRef{JobID: jobID, TaskID: taskID})
	if err != nil {
		return err
	}

	b.mu.Lock()
	defer b.mu.Unlock()
	queueName, err := b.declareQueueLocked(jobID)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return b.ch.PublishWithContext(ctx, "", queueName, false, false, amqp.Publishing{
		ContentType:  "application/json",
		DeliveryMode: amqp.Persistent,
		Body:         payload,
	})
}

func (b *rabbitMQTaskBroker) DequeueTask(jobID string, timeout time.Duration) (*queuedTaskDelivery, error) {
	deadline := time.Now().Add(timeout)
	for {
		b.mu.Lock()
		queueName, err := b.declareQueueLocked(jobID)
		if err != nil {
			b.mu.Unlock()
			return nil, err
		}
		delivery, ok, err := b.ch.Get(queueName, false)
		b.mu.Unlock()
		if err != nil {
			return nil, fmt.Errorf("get rabbitmq task: %w", err)
		}
		if ok {
			var ref queuedTaskRef
			if err := json.Unmarshal(delivery.Body, &ref); err != nil {
				_ = delivery.Ack(false)
				return nil, fmt.Errorf("decode rabbitmq task: %w", err)
			}
			return &queuedTaskDelivery{
				queuedTaskRef: ref,
				ack: func() error {
					b.mu.Lock()
					defer b.mu.Unlock()
					return delivery.Ack(false)
				},
				nack: func(requeue bool) error {
					b.mu.Lock()
					defer b.mu.Unlock()
					return delivery.Nack(false, requeue)
				},
			}, nil
		}
		if timeout <= 0 || time.Now().After(deadline) {
			return nil, nil
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func newTaskBroker(cfg appConfig) (taskBroker, error) {
	switch strings.ToLower(strings.TrimSpace(cfg.Broker)) {
	case "", "memory", "direct":
		return memoryTaskBroker{}, nil
	case "rabbitmq", "amqp":
		return newRabbitMQTaskBroker(cfg.RabbitMQURL, cfg.RabbitMQQueuePrefix)
	default:
		return nil, fmt.Errorf("unsupported broker %q", cfg.Broker)
	}
}
