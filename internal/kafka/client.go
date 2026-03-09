package kafka

import (
	"context"
	"fmt"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

// AuthConfig holds authentication configuration
type AuthConfig struct {
	SASLMechanism string
	Username      string
	Password      string
	UseTLS        bool
}

// Client wraps Kafka admin operations
type Client struct {
	bootstrapServers string
	adminClient      *kafka.AdminClient
	authConfig       *AuthConfig
}

// NewClient creates a new Kafka client
func NewClient(bootstrapServers string) (*Client, error) {
	return NewClientWithAuth(bootstrapServers, nil)
}

// NewClientWithAuth creates a new Kafka client with authentication
func NewClientWithAuth(bootstrapServers string, auth *AuthConfig) (*Client, error) {
	config := &kafka.ConfigMap{
		"bootstrap.servers": bootstrapServers,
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

	adminClient, err := kafka.NewAdminClient(config)
	if err != nil {
		return nil, fmt.Errorf("failed to create admin client: %w", err)
	}

	return &Client{
		bootstrapServers: bootstrapServers,
		adminClient:      adminClient,
		authConfig:       auth,
	}, nil
}

// Close closes the admin client
func (c *Client) Close() {
	if c.adminClient != nil {
		c.adminClient.Close()
	}
}

// BootstrapServers returns the configured bootstrap servers
func (c *Client) BootstrapServers() string {
	return c.bootstrapServers
}

// IsConnected checks if the client can reach the Kafka cluster
func (c *Client) IsConnected() bool {
	if c.adminClient == nil {
		return false
	}
	// Use a short timeout for health check
	_, err := c.adminClient.GetMetadata(nil, true, 1000)
	return err == nil
}

// AuthConfig returns the authentication configuration
func (c *Client) AuthConfig() *AuthConfig {
	return c.authConfig
}

// ListTopics returns a list of available topics
func (c *Client) ListTopics() ([]string, error) {
	metadata, err := c.adminClient.GetMetadata(nil, true, int(5*time.Second/time.Millisecond))
	if err != nil {
		return nil, fmt.Errorf("failed to get metadata: %w", err)
	}

	topics := make([]string, 0, len(metadata.Topics))
	for topic := range metadata.Topics {
		topics = append(topics, topic)
	}
	return topics, nil
}

// GetBrokerInfo returns information about connected brokers
func (c *Client) GetBrokerInfo() ([]string, error) {
	metadata, err := c.adminClient.GetMetadata(nil, true, int(5*time.Second/time.Millisecond))
	if err != nil {
		return nil, fmt.Errorf("failed to get metadata: %w", err)
	}

	brokers := make([]string, 0, len(metadata.Brokers))
	for _, broker := range metadata.Brokers {
		brokers = append(brokers, fmt.Sprintf("%s:%d", broker.Host, broker.Port))
	}
	return brokers, nil
}

// ConsumerGroupInfo contains information about a consumer group
type ConsumerGroupInfo struct {
	GroupID     string
	State       string
	Coordinator string
}

// PartitionLag contains lag information for a single partition
type PartitionLag struct {
	Partition     int32
	CurrentOffset int64
	EndOffset     int64
	Lag           int64
}

// ConsumerGroupDetail contains detailed information about a consumer group
type ConsumerGroupDetail struct {
	GroupID    string
	State      string
	Topic      string
	Partitions []PartitionLag
	TotalLag   int64
}

// ListConsumerGroups returns all consumer groups
func (c *Client) ListConsumerGroups() ([]ConsumerGroupInfo, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	result, err := c.adminClient.ListConsumerGroups(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to list consumer groups: %w", err)
	}

	var groups []ConsumerGroupInfo
	for _, g := range result.Valid {
		groups = append(groups, ConsumerGroupInfo{
			GroupID: g.GroupID,
			State:   g.State.String(),
		})
	}
	return groups, nil
}

// DescribeConsumerGroup returns detailed information about a consumer group
func (c *Client) DescribeConsumerGroup(groupID string) ([]ConsumerGroupDetail, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Describe the consumer group to get its offsets
	descResult, err := c.adminClient.DescribeConsumerGroups(ctx, []string{groupID})
	if err != nil {
		return nil, fmt.Errorf("failed to describe consumer group: %w", err)
	}

	if len(descResult.ConsumerGroupDescriptions) == 0 {
		return nil, fmt.Errorf("consumer group not found: %s", groupID)
	}

	groupDesc := descResult.ConsumerGroupDescriptions[0]
	if groupDesc.Error.Code() != kafka.ErrNoError {
		return nil, fmt.Errorf("error describing group: %v", groupDesc.Error)
	}

	// Get committed offsets for the group
	offsetsResult, err := c.adminClient.ListConsumerGroupOffsets(ctx, []kafka.ConsumerGroupTopicPartitions{
		{Group: groupID},
	})
	if err != nil {
		return nil, fmt.Errorf("failed to list consumer group offsets: %w", err)
	}

	if len(offsetsResult.ConsumerGroupsTopicPartitions) == 0 {
		return nil, nil // No offsets committed yet
	}

	groupOffsets := offsetsResult.ConsumerGroupsTopicPartitions[0]

	// Organize by topic
	topicPartitions := make(map[string][]kafka.TopicPartition)
	for _, tp := range groupOffsets.Partitions {
		if tp.Topic == nil {
			continue
		}
		topic := *tp.Topic
		topicPartitions[topic] = append(topicPartitions[topic], tp)
	}

	var details []ConsumerGroupDetail
	for topic, partitions := range topicPartitions {
		detail := ConsumerGroupDetail{
			GroupID: groupID,
			State:   groupDesc.State.String(),
			Topic:   topic,
		}

		// Get end offsets for these partitions
		endOffsets, err := c.getEndOffsets(topic, partitions)
		if err != nil {
			// Continue without end offsets
			endOffsets = make(map[int32]int64)
		}

		for _, tp := range partitions {
			currentOffset := int64(tp.Offset)
			endOffset := endOffsets[tp.Partition]
			lag := int64(0)
			if currentOffset >= 0 && endOffset > currentOffset {
				lag = endOffset - currentOffset
			}

			detail.Partitions = append(detail.Partitions, PartitionLag{
				Partition:     tp.Partition,
				CurrentOffset: currentOffset,
				EndOffset:     endOffset,
				Lag:           lag,
			})
			detail.TotalLag += lag
		}

		details = append(details, detail)
	}

	return details, nil
}

// getEndOffsets fetches the end offsets for partitions
func (c *Client) getEndOffsets(topic string, partitions []kafka.TopicPartition) (map[int32]int64, error) {
	// Create a temporary consumer to get watermarks
	config := &kafka.ConfigMap{
		"bootstrap.servers": c.bootstrapServers,
		"group.id":          fmt.Sprintf("lazy-kafka-offsets-%d", time.Now().UnixNano()),
	}

	if c.authConfig != nil && c.authConfig.SASLMechanism != "" {
		(*config)["security.protocol"] = "SASL_PLAINTEXT"
		if c.authConfig.UseTLS {
			(*config)["security.protocol"] = "SASL_SSL"
		}
		(*config)["sasl.mechanism"] = c.authConfig.SASLMechanism
		(*config)["sasl.username"] = c.authConfig.Username
		(*config)["sasl.password"] = c.authConfig.Password
	} else if c.authConfig != nil && c.authConfig.UseTLS {
		(*config)["security.protocol"] = "SSL"
	}

	consumer, err := kafka.NewConsumer(config)
	if err != nil {
		return nil, err
	}
	defer consumer.Close()

	result := make(map[int32]int64)
	for _, tp := range partitions {
		_, high, err := consumer.QueryWatermarkOffsets(topic, tp.Partition, 5000)
		if err != nil {
			continue
		}
		result[tp.Partition] = high
	}

	return result, nil
}

// ResetConsumerGroupOffsets resets offsets for a consumer group
func (c *Client) ResetConsumerGroupOffsets(groupID, topic string, offsetType string, specificOffset int64) error {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// Get topic partitions
	metadata, err := c.adminClient.GetMetadata(&topic, false, 5000)
	if err != nil {
		return fmt.Errorf("failed to get topic metadata: %w", err)
	}

	topicMeta, ok := metadata.Topics[topic]
	if !ok {
		return fmt.Errorf("topic not found: %s", topic)
	}

	var topicPartitions []kafka.TopicPartition
	for _, p := range topicMeta.Partitions {
		var offset kafka.Offset
		switch offsetType {
		case "earliest":
			offset = kafka.OffsetBeginning
		case "latest":
			offset = kafka.OffsetEnd
		case "specific":
			offset = kafka.Offset(specificOffset)
		default:
			return fmt.Errorf("invalid offset type: %s", offsetType)
		}

		topicPartitions = append(topicPartitions, kafka.TopicPartition{
			Topic:     &topic,
			Partition: p.ID,
			Offset:    offset,
		})
	}

	// Alter consumer group offsets
	_, err = c.adminClient.AlterConsumerGroupOffsets(ctx, []kafka.ConsumerGroupTopicPartitions{
		{
			Group:      groupID,
			Partitions: topicPartitions,
		},
	})
	if err != nil {
		return fmt.Errorf("failed to reset offsets: %w", err)
	}

	return nil
}
