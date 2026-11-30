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
	const maxRetries = 10
	const retryDelay = 300 * time.Millisecond
	for _, topicName := range topicNames {
		if strings.TrimSpace(topicName) == "" {
			continue
		}
		visible := false
		for i := 0; i < maxRetries; i++ {
			partitions, pErr := conn.ReadPartitions(topicName)
			if pErr == nil && len(partitions) > 0 {
				visible = true
				break
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(retryDelay):
			}
		}
		if !visible {
			return fmt.Errorf("topic %q not visible in kafka metadata after retries", topicName)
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

type ProducerRetryConfig struct {
	MaxAttempts     int
	InitialInterval time.Duration
	MaxInterval     time.Duration
}

type ProducerCircuitBreakerConfig struct {
	FailureThreshold uint32
	SuccessThreshold uint32
	OpenTimeout      time.Duration
}

type ProducerConfig struct {
	Brokers        string
	Retry          ProducerRetryConfig
	CircuitBreaker ProducerCircuitBreakerConfig
}

// producer wraps kafka.Writer for publishing messages and implements Producer.
type producer struct {
	writer *kafka.Writer
	cb     *resilience.CircuitBreaker
	retry  ProducerRetryConfig
}

// NewProducer creates a new Kafka Producer with defaults.
func NewProducer(brokers string) Producer {
	return NewProducerWithConfig(ProducerConfig{Brokers: brokers})
}

// NewProducerWithCircuitBreaker preserves compatibility for callers passing a circuit breaker.
func NewProducerWithCircuitBreaker(brokers string, cb *resilience.CircuitBreaker) Producer {
	p := NewProducerWithConfig(ProducerConfig{Brokers: brokers})
	if cb != nil {
		if pp, ok := p.(*producer); ok {
			pp.cb = cb
		}
	}
	return p
}

// NewProducerWithConfig creates a new Producer with explicit retry/circuit-breaker config.
func NewProducerWithConfig(cfg ProducerConfig) Producer {
	brokerList := strings.Split(cfg.Brokers, ",")
	for i := range brokerList {
		brokerList[i] = strings.TrimSpace(brokerList[i])
	}

	writer := &kafka.Writer{
		Addr:         kafka.TCP(brokerList...),
		Balancer:     &kafka.LeastBytes{},
		BatchTimeout: 10 * time.Millisecond,
		Async:        false,
	}

	retryCfg := cfg.Retry
	if retryCfg.MaxAttempts <= 0 {
		retryCfg.MaxAttempts = 2
	}
	if retryCfg.InitialInterval <= 0 {
		retryCfg.InitialInterval = 100 * time.Millisecond
	}
	if retryCfg.MaxInterval <= 0 {
		retryCfg.MaxInterval = 500 * time.Millisecond
	}
	cbCfg := cfg.CircuitBreaker
	if cbCfg.FailureThreshold == 0 {
		cbCfg.FailureThreshold = 5
	}
	if cbCfg.SuccessThreshold == 0 {
		cbCfg.SuccessThreshold = 1
	}
	if cbCfg.OpenTimeout <= 0 {
		cbCfg.OpenTimeout = 10 * time.Second
	}

	cb := resilience.NewCircuitBreaker(resilience.CircuitBreakerConfig{
		Name:             "kafka-producer",
		FailureThreshold: cbCfg.FailureThreshold,
		SuccessThreshold: cbCfg.SuccessThreshold,
		OpenTimeout:      cbCfg.OpenTimeout,
	})

	return &producer{writer: writer, cb: cb, retry: retryCfg}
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
	return p.PublishRaw(ctx, topic, key, data)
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
			MaxAttempts:     p.retry.MaxAttempts,
			InitialInterval: p.retry.InitialInterval,
			MaxInterval:     p.retry.MaxInterval,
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
