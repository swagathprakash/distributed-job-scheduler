package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/segmentio/kafka-go"
	"github.com/swagathprakash/distributed-job-scheduler/internal/resilience"
)

// Topic naming convention helper for capabilities.
func CapabilityTopic(jobType string) string {
	return fmt.Sprintf("jobs.%s", jobType)
}

// Consumer group naming convention helper for worker capabilities.
func WorkerConsumerGroup(jobType string) string {
	return fmt.Sprintf("workers.%s", jobType)
}

// TopicConfig defines configuration for topic creation.
type TopicConfig struct {
	NumPartitions     int
	ReplicationFactor int
}

// EnsureTopics creates the specified topics if they do not exist.
// After creating topics it polls Kafka metadata until every topic is visible
// (up to 5 retries × 300 ms), so callers can publish immediately after.
func EnsureTopics(ctx context.Context, brokers string, topicNames []string, cfg TopicConfig) error {
	if len(topicNames) == 0 {
		return nil
	}

	brokerList := strings.Split(brokers, ",")
	if len(brokerList) == 0 || brokerList[0] == "" {
		return errors.New("no kafka brokers provided")
	}

	conn, err := kafka.DialContext(ctx, "tcp", strings.TrimSpace(brokerList[0]))
	if err != nil {
		return fmt.Errorf("failed to dial kafka broker %s: %w", brokerList[0], err)
	}
	defer conn.Close()

	topicConfigs := make([]kafka.TopicConfig, 0, len(topicNames))
	for _, topic := range topicNames {
		if strings.TrimSpace(topic) == "" {
			continue
		}
		topicConfigs = append(topicConfigs, kafka.TopicConfig{
			Topic:             topic,
			NumPartitions:     cfg.NumPartitions,
			ReplicationFactor: cfg.ReplicationFactor,
		})
	}

	if len(topicConfigs) == 0 {
		return nil
	}

	err = conn.CreateTopics(topicConfigs...)
	if err != nil && !errors.Is(err, kafka.TopicAlreadyExists) {
		return fmt.Errorf("failed to create topics: %w", err)
	}

	// Poll until every requested topic appears in broker metadata.
	// Kafka may take a brief moment to make a freshly-created topic
	// available for producers, so we retry to avoid "Unknown Topic Or
	// Partition" errors on the very first publish.
	const maxRetries = 5
	const retryDelay = 300 * time.Millisecond
	for _, topicName := range topicNames {
		if strings.TrimSpace(topicName) == "" {
			continue
		}
		for i := 0; i < maxRetries; i++ {
			partitions, pErr := conn.ReadPartitions(topicName)
			if pErr == nil && len(partitions) > 0 {
				break
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(retryDelay):
			}
		}
	}

	return nil
}

// Ping checks whether at least one Kafka broker can be reached.
func Ping(ctx context.Context, brokers string) error {
	brokerList := strings.Split(brokers, ",")
	if len(brokerList) == 0 || strings.TrimSpace(brokerList[0]) == "" {
		return errors.New("no kafka brokers provided")
	}

	var lastErr error
	for _, broker := range brokerList {
		addr := strings.TrimSpace(broker)
		if addr == "" {
			continue
		}
		conn, err := kafka.DialContext(ctx, "tcp", addr)
		if err == nil {
			_ = conn.Close()
			return nil
		}
		lastErr = err
	}

	if lastErr != nil {
		return fmt.Errorf("failed to reach kafka brokers: %w", lastErr)
	}
	return errors.New("no valid kafka broker address found")
}

// Producer defines methods for publishing messages to Kafka.
type Producer interface {
	Publish(ctx context.Context, topic, key string, payload any) error
	PublishRaw(ctx context.Context, topic, key string, payload []byte) error
	CircuitBreaker() *resilience.CircuitBreaker
	Close() error
}

// producer wraps kafka.Writer for publishing messages and implements Producer.
type producer struct {
	writer *kafka.Writer
	cb     *resilience.CircuitBreaker
}

// NewProducer creates a new kafka.Writer wrapper with an integrated circuit breaker.
func NewProducer(brokers string) Producer {
	return NewProducerWithCircuitBreaker(brokers, nil)
}

// NewProducerWithCircuitBreaker creates a new Producer with a custom or default circuit breaker.
func NewProducerWithCircuitBreaker(brokers string, cb *resilience.CircuitBreaker) Producer {
	brokerList := strings.Split(brokers, ",")
	for i := range brokerList {
		brokerList[i] = strings.TrimSpace(brokerList[i])
	}

	writer := &kafka.Writer{
		Addr:         kafka.TCP(brokerList...),
		Balancer:     &kafka.LeastBytes{},
		BatchTimeout: 10 * time.Millisecond,
		Async:        false,
	}

	if cb == nil {
		cb = resilience.NewCircuitBreaker(resilience.CircuitBreakerConfig{
			Name:             "kafka-producer",
			FailureThreshold: 5,
			SuccessThreshold: 1,
			OpenTimeout:      10 * time.Second,
		})
	}

	return &producer{
		writer: writer,
		cb:     cb,
	}
}

// CircuitBreaker returns the underlying circuit breaker.
func (p *producer) CircuitBreaker() *resilience.CircuitBreaker {
	return p.cb
}

// Publish sends a JSON-serializable message with circuit breaker and retry protection.
func (p *producer) Publish(ctx context.Context, topic, key string, payload any) error {
	data, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("failed to marshal kafka message: %w", err)
	}

	msg := kafka.Message{
		Topic: topic,
		Key:   []byte(key),
		Value: data,
		Time:  time.Now().UTC(),
	}

	return p.cb.Execute(ctx, func(opCtx context.Context) error {
		return resilience.Retry(opCtx, resilience.RetryConfig{
			MaxAttempts:     2,
			InitialInterval: 100 * time.Millisecond,
			MaxInterval:     500 * time.Millisecond,
			Multiplier:      2.0,
		}, func(rCtx context.Context) error {
			return p.writer.WriteMessages(rCtx, msg)
		})
	})
}

// PublishRaw sends raw payload bytes directly with circuit breaker and retry protection.
func (p *producer) PublishRaw(ctx context.Context, topic, key string, payload []byte) error {
	msg := kafka.Message{
		Topic: topic,
		Key:   []byte(key),
		Value: payload,
		Time:  time.Now().UTC(),
	}

	return p.cb.Execute(ctx, func(opCtx context.Context) error {
		return resilience.Retry(opCtx, resilience.RetryConfig{
			MaxAttempts:     2,
			InitialInterval: 100 * time.Millisecond,
			MaxInterval:     500 * time.Millisecond,
			Multiplier:      2.0,
		}, func(rCtx context.Context) error {
			return p.writer.WriteMessages(rCtx, msg)
		})
	})
}

// Close closes the producer writer.
func (p *producer) Close() error {
	return p.writer.Close()
}

// Consumer defines methods for consuming messages from Kafka.
type Consumer interface {
	FetchMessage(ctx context.Context) (kafka.Message, error)
	CommitMessages(ctx context.Context, msgs ...kafka.Message) error
	ReadMessage(ctx context.Context) (kafka.Message, error)
	Close() error
}

// consumer wraps kafka.Reader for consuming messages and implements Consumer.
type consumer struct {
	reader *kafka.Reader
}

// ConsumerConfig configures a Kafka consumer reader.
type ConsumerConfig struct {
	Brokers  string
	Topic    string
	GroupID  string
	MinBytes int
	MaxBytes int
}

// NewConsumer creates a new Kafka Consumer.
func NewConsumer(cfg ConsumerConfig) Consumer {
	brokerList := strings.Split(cfg.Brokers, ",")
	for i := range brokerList {
		brokerList[i] = strings.TrimSpace(brokerList[i])
	}

	minBytes := cfg.MinBytes
	if minBytes <= 0 {
		minBytes = 10e3 // 10KB
	}
	maxBytes := cfg.MaxBytes
	if maxBytes <= 0 {
		maxBytes = 10e6 // 10MB
	}

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:  brokerList,
		GroupID:  cfg.GroupID,
		Topic:    cfg.Topic,
		MinBytes: minBytes,
		MaxBytes: maxBytes,
	})

	return &consumer{reader: reader}
}

// FetchMessage reads a message from Kafka.
func (c *consumer) FetchMessage(ctx context.Context) (kafka.Message, error) {
	return c.reader.FetchMessage(ctx)
}

// CommitMessages commits offsets for processed messages.
func (c *consumer) CommitMessages(ctx context.Context, msgs ...kafka.Message) error {
	return c.reader.CommitMessages(ctx, msgs...)
}

// ReadMessage reads and automatically commits the offset.
func (c *consumer) ReadMessage(ctx context.Context) (kafka.Message, error) {
	return c.reader.ReadMessage(ctx)
}

// Close closes the consumer reader.
func (c *consumer) Close() error {
	return c.reader.Close()
}
