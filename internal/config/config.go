package config

import (
	"encoding/json"
	"os"
	"path/filepath"
)

// SASLMechanism represents the SASL authentication mechanism
type SASLMechanism string

const (
	SASLNone      SASLMechanism = ""
	SASLPlain     SASLMechanism = "PLAIN"
	SASLSCRAM256  SASLMechanism = "SCRAM-SHA-256"
	SASLSCRAM512  SASLMechanism = "SCRAM-SHA-512"
)

// Broker represents a saved broker connection
type Broker struct {
	Name                 string        `json:"name"`
	BootstrapServers     string        `json:"bootstrap_servers"`
	SASLMechanism        SASLMechanism `json:"sasl_mechanism,omitempty"`
	Username             string        `json:"username,omitempty"`
	Password             string        `json:"password,omitempty"`
	UseTLS               bool          `json:"use_tls,omitempty"`
	DefaultConsumerGroup string        `json:"default_consumer_group,omitempty"`
	FavoriteTopics       []string      `json:"favorite_topics,omitempty"`
}

// HasAuth returns true if the broker has authentication configured
func (b Broker) HasAuth() bool {
	return b.SASLMechanism != SASLNone && b.Username != ""
}

// Config holds the application configuration
type Config struct {
	Brokers      []Broker `json:"brokers"`
	LastUsedName string   `json:"last_used_name,omitempty"`
}

// GetConfigDir returns the configuration directory path
func GetConfigDir() (string, error) {
	home, err := os.UserHomeDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(home, ".config", "lazy-kafka"), nil
}

// configPath returns the configuration file path
func configPath() (string, error) {
	dir, err := GetConfigDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(dir, "config.json"), nil
}

// Load loads the configuration from disk
func Load() (*Config, error) {
	path, err := configPath()
	if err != nil {
		return nil, err
	}

	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			// Return empty config if file doesn't exist
			return &Config{Brokers: []Broker{}}, nil
		}
		return nil, err
	}

	var cfg Config
	if err := json.Unmarshal(data, &cfg); err != nil {
		return nil, err
	}

	return &cfg, nil
}

// Save saves the configuration to disk
func (c *Config) Save() error {
	dir, err := GetConfigDir()
	if err != nil {
		return err
	}

	// Create config directory if it doesn't exist
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}

	path, err := configPath()
	if err != nil {
		return err
	}

	data, err := json.MarshalIndent(c, "", "  ")
	if err != nil {
		return err
	}

	// Use restrictive permissions since we're storing credentials
	return os.WriteFile(path, data, 0600)
}

// AddBroker adds or updates a broker in the configuration
func (c *Config) AddBroker(broker Broker) {
	// Check if broker with same name exists and update it
	for i, b := range c.Brokers {
		if b.Name == broker.Name {
			c.Brokers[i] = broker
			return
		}
	}
	// Add new broker
	c.Brokers = append(c.Brokers, broker)
}

// RemoveBroker removes a broker by name
func (c *Config) RemoveBroker(name string) {
	for i, b := range c.Brokers {
		if b.Name == name {
			c.Brokers = append(c.Brokers[:i], c.Brokers[i+1:]...)
			return
		}
	}
}

// GetBroker returns a broker by name
func (c *Config) GetBroker(name string) *Broker {
	for i := range c.Brokers {
		if c.Brokers[i].Name == name {
			return &c.Brokers[i]
		}
	}
	return nil
}

// IsFavoriteTopic checks if a topic is favorited for a broker
func (c *Config) IsFavoriteTopic(brokerName, topic string) bool {
	broker := c.GetBroker(brokerName)
	if broker == nil {
		return false
	}
	for _, t := range broker.FavoriteTopics {
		if t == topic {
			return true
		}
	}
	return false
}

// ToggleFavoriteTopic toggles the favorite status of a topic
func (c *Config) ToggleFavoriteTopic(brokerName, topic string) bool {
	broker := c.GetBroker(brokerName)
	if broker == nil {
		return false
	}

	// Check if already favorited
	for i, t := range broker.FavoriteTopics {
		if t == topic {
			// Remove from favorites
			broker.FavoriteTopics = append(broker.FavoriteTopics[:i], broker.FavoriteTopics[i+1:]...)
			return false
		}
	}

	// Add to favorites
	broker.FavoriteTopics = append(broker.FavoriteTopics, topic)
	return true
}
