package kafka

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

// Consumer wraps Kafka consumer operations
type Consumer struct {
	consumer *kafka.Consumer
	running  bool
	mu       sync.Mutex
	closed   bool
	wg       sync.WaitGroup // tracks the consumer goroutine
}

// ConsumedMessage represents a consumed message
type ConsumedMessage struct {
	Topic     string
	Partition int32
	Offset    int64
	Key       string
	Value     string
	Headers   []Header
	Timestamp time.Time
}

// NewConsumer creates a new Kafka consumer
func NewConsumer(bootstrapServers, groupID string) (*Consumer, error) {
	return NewConsumerWithAuth(bootstrapServers, groupID, "earliest", nil)
}

// NewConsumerWithAuth creates a new Kafka consumer with authentication
func NewConsumerWithAuth(bootstrapServers, groupID, offsetReset string, auth *AuthConfig) (*Consumer, error) {
	if offsetReset == "" {
		offsetReset = "earliest"
	}
	config := &kafka.ConfigMap{
		"bootstrap.servers":  bootstrapServers,
		"group.id":           groupID,
		"auto.offset.reset":  offsetReset,
		"enable.auto.commit": true,
	}

	if auth != nil && auth.SASLMechanism != "" {
		(*config)["security.protocol"] = "SASL_PLAINTEXT"
		if auth.UseTLS {
			(*config)["security.protocol"] = "SASL_SSL"
		}
		(*config)["sasl.mechanism"] = auth.SASLMechanism
		(*config)["sasl.username"] = auth.Username
		(*config)["sasl.password"] = auth.Password
	} else if auth != nil && auth.UseTLS {
		(*config)["security.protocol"] = "SSL"
	}

	c, err := kafka.NewConsumer(config)
	if err != nil {
		return nil, fmt.Errorf("failed to create consumer: %w", err)
	}

	return &Consumer{consumer: c}, nil
}

// Close closes the consumer (safe to call multiple times)
func (c *Consumer) Close() {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return
	}
	c.closed = true
	c.running = false
	c.mu.Unlock()

	// Wait for the consumer goroutine to exit before closing
	// This prevents crashes from closing while ReadMessage is in progress
	c.wg.Wait()

	c.mu.Lock()
	defer c.mu.Unlock()
	if c.consumer != nil {
		c.consumer.Close()
		c.consumer = nil
	}
}

// Subscribe subscribes to the specified topics
func (c *Consumer) Subscribe(topics []string) error {
	return c.consumer.SubscribeTopics(topics, nil)
}

// Start begins consuming messages and sends them to the provided channel
func (c *Consumer) Start(ctx context.Context, msgChan chan<- ConsumedMessage, errChan chan<- error) {
	c.mu.Lock()
	c.running = true
	c.mu.Unlock()

	c.wg.Add(1)
	go func() {
		defer c.wg.Done()

		for {
			// Check if we should stop
			c.mu.Lock()
			if !c.running || c.closed {
				c.mu.Unlock()
				return
			}
			consumer := c.consumer
			c.mu.Unlock()

			if consumer == nil {
				return
			}

			select {
			case <-ctx.Done():
				c.mu.Lock()
				c.running = false
				c.mu.Unlock()
				return
			default:
				msg, err := consumer.ReadMessage(100 * time.Millisecond)
				if err != nil {
					// Check if we're still running after the read
					c.mu.Lock()
					stillRunning := c.running && !c.closed
					c.mu.Unlock()

					if !stillRunning {
						return
					}

					// Timeout is expected when no messages are available
					if kafkaErr, ok := err.(kafka.Error); ok && kafkaErr.Code() == kafka.ErrTimedOut {
						continue
					}
					errChan <- fmt.Errorf("consumer error: %w", err)
					continue
				}

				// Check again if we should stop before processing
				c.mu.Lock()
				if !c.running || c.closed {
					c.mu.Unlock()
					return
				}
				c.mu.Unlock()

				// Convert headers
				var headers []Header
				for _, h := range msg.Headers {
					headers = append(headers, Header{
						Key:   h.Key,
						Value: string(h.Value),
					})
				}

				consumedMsg := ConsumedMessage{
					Topic:     *msg.TopicPartition.Topic,
					Partition: msg.TopicPartition.Partition,
					Offset:    int64(msg.TopicPartition.Offset),
					Value:     string(msg.Value),
					Headers:   headers,
					Timestamp: msg.Timestamp,
				}
				if msg.Key != nil {
					consumedMsg.Key = string(msg.Key)
				}

				select {
				case msgChan <- consumedMsg:
				case <-ctx.Done():
					c.mu.Lock()
					c.running = false
					c.mu.Unlock()
					return
				}
			}
		}
	}()
}

// Stop stops the consumer
func (c *Consumer) Stop() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.running = false
}

// IsRunning returns whether the consumer is actively consuming
func (c *Consumer) IsRunning() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.running
}

// FetchMessage fetches a single message by topic, partition, and offset
func FetchMessage(bootstrapServers, topic string, partition int32, offset int64, auth *AuthConfig) (*ConsumedMessage, error) {
	config := &kafka.ConfigMap{
		"bootstrap.servers":  bootstrapServers,
		"group.id":           fmt.Sprintf("lazy-kafka-fetch-%d", time.Now().UnixNano()),
		"auto.offset.reset":  "earliest",
		"enable.auto.commit": false,
	}

	if auth != nil && auth.SASLMechanism != "" {
		(*config)["security.protocol"] = "SASL_PLAINTEXT"
		if auth.UseTLS {
			(*config)["security.protocol"] = "SASL_SSL"
		}
		(*config)["sasl.mechanism"] = auth.SASLMechanism
		(*config)["sasl.username"] = auth.Username
		(*config)["sasl.password"] = auth.Password
	} else if auth != nil && auth.UseTLS {
		(*config)["security.protocol"] = "SSL"
	}

	c, err := kafka.NewConsumer(config)
	if err != nil {
		return nil, fmt.Errorf("failed to create consumer: %w", err)
	}
	defer c.Close()

	// Assign to the specific partition
	tp := kafka.TopicPartition{
		Topic:     &topic,
		Partition: partition,
		Offset:    kafka.Offset(offset),
	}
	if err := c.Assign([]kafka.TopicPartition{tp}); err != nil {
		return nil, fmt.Errorf("failed to assign partition: %w", err)
	}

	// Read message with timeout
	msg, err := c.ReadMessage(10 * time.Second)
	if err != nil {
		if kafkaErr, ok := err.(kafka.Error); ok && kafkaErr.Code() == kafka.ErrTimedOut {
			return nil, fmt.Errorf("timeout: no message at partition %d offset %d", partition, offset)
		}
		return nil, fmt.Errorf("failed to read message: %w", err)
	}

	// Convert headers
	var headers []Header
	for _, h := range msg.Headers {
		headers = append(headers, Header{
			Key:   h.Key,
			Value: string(h.Value),
		})
	}

	consumedMsg := &ConsumedMessage{
		Topic:     *msg.TopicPartition.Topic,
		Partition: msg.TopicPartition.Partition,
		Offset:    int64(msg.TopicPartition.Offset),
		Value:     string(msg.Value),
		Headers:   headers,
		Timestamp: msg.Timestamp,
	}
	if msg.Key != nil {
		consumedMsg.Key = string(msg.Key)
	}

	return consumedMsg, nil
}
