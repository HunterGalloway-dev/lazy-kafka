package kafka

import (
	"fmt"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

// Producer wraps Kafka producer operations
type Producer struct {
	producer *kafka.Producer
}

// Header represents a Kafka message header
type Header struct {
	Key   string
	Value string
}

// ProducedMessage represents a successfully produced message
type ProducedMessage struct {
	Topic     string
	Partition int32
	Offset    int64
	Key       string
	Value     string
	Headers   []Header
	Timestamp time.Time
}

// NewProducer creates a new Kafka producer
func NewProducer(bootstrapServers string) (*Producer, error) {
	return NewProducerWithAuth(bootstrapServers, nil)
}

// NewProducerWithAuth creates a new Kafka producer with authentication
func NewProducerWithAuth(bootstrapServers string, auth *AuthConfig) (*Producer, error) {
	config := &kafka.ConfigMap{
		"bootstrap.servers": bootstrapServers,
		"acks":              "all",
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

	p, err := kafka.NewProducer(config)
	if err != nil {
		return nil, fmt.Errorf("failed to create producer: %w", err)
	}

	return &Producer{producer: p}, nil
}

// Close closes the producer
func (p *Producer) Close() {
	if p.producer != nil {
		p.producer.Flush(5000)
		p.producer.Close()
	}
}

// Produce sends a message to the specified topic
func (p *Producer) Produce(topic, key, value string, headers []Header) (*ProducedMessage, error) {
	deliveryChan := make(chan kafka.Event)
	defer close(deliveryChan)

	var keyBytes []byte
	if key != "" {
		keyBytes = []byte(key)
	}

	// Convert headers
	var kafkaHeaders []kafka.Header
	for _, h := range headers {
		kafkaHeaders = append(kafkaHeaders, kafka.Header{
			Key:   h.Key,
			Value: []byte(h.Value),
		})
	}

	err := p.producer.Produce(&kafka.Message{
		TopicPartition: kafka.TopicPartition{Topic: &topic, Partition: kafka.PartitionAny},
		Key:            keyBytes,
		Value:          []byte(value),
		Headers:        kafkaHeaders,
	}, deliveryChan)
	if err != nil {
		return nil, fmt.Errorf("failed to produce message: %w", err)
	}

	// Wait for delivery report
	select {
	case e := <-deliveryChan:
		m := e.(*kafka.Message)
		if m.TopicPartition.Error != nil {
			return nil, fmt.Errorf("delivery failed: %w", m.TopicPartition.Error)
		}
		return &ProducedMessage{
			Topic:     *m.TopicPartition.Topic,
			Partition: m.TopicPartition.Partition,
			Offset:    int64(m.TopicPartition.Offset),
			Key:       key,
			Value:     value,
			Headers:   headers,
			Timestamp: m.Timestamp,
		}, nil
	case <-time.After(10 * time.Second):
		return nil, fmt.Errorf("delivery timeout")
	}
}
