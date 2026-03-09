package config

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// RequestHeader represents a header key-value pair
type RequestHeader struct {
	Key   string `json:"key"`
	Value string `json:"value"`
}

// SavedRequest represents a saved Kafka message request
type SavedRequest struct {
	Name    string          `json:"name"`
	Key     string          `json:"key,omitempty"`
	Headers []RequestHeader `json:"headers,omitempty"`
	Body    json.RawMessage `json:"body"`
}

// GetRequestsDir returns the path to the requests directory
func GetRequestsDir() (string, error) {
	configDir, err := GetConfigDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(configDir, "requests"), nil
}

// ListRequests returns all saved requests
func ListRequests() ([]SavedRequest, error) {
	dir, err := GetRequestsDir()
	if err != nil {
		return nil, err
	}

	// Create directory if it doesn't exist
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, fmt.Errorf("failed to create requests directory: %w", err)
	}

	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("failed to read requests directory: %w", err)
	}

	var requests []SavedRequest
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}

		name := entry.Name()
		if !strings.HasSuffix(name, ".json") {
			continue
		}

		req, err := LoadRequest(strings.TrimSuffix(name, ".json"))
		if err != nil {
			continue // Skip invalid files
		}
		requests = append(requests, *req)
	}

	return requests, nil
}

// LoadRequest loads a saved request by name
func LoadRequest(name string) (*SavedRequest, error) {
	dir, err := GetRequestsDir()
	if err != nil {
		return nil, err
	}

	filename := filepath.Join(dir, sanitizeFilename(name)+".json")
	data, err := os.ReadFile(filename)
	if err != nil {
		return nil, fmt.Errorf("failed to read request file: %w", err)
	}

	var req SavedRequest
	if err := json.Unmarshal(data, &req); err != nil {
		return nil, fmt.Errorf("failed to parse request file: %w", err)
	}

	return &req, nil
}

// SaveRequest saves a request to disk
func SaveRequest(req *SavedRequest) error {
	dir, err := GetRequestsDir()
	if err != nil {
		return err
	}

	// Create directory if it doesn't exist
	if err := os.MkdirAll(dir, 0755); err != nil {
		return fmt.Errorf("failed to create requests directory: %w", err)
	}

	data, err := json.MarshalIndent(req, "", "  ")
	if err != nil {
		return fmt.Errorf("failed to marshal request: %w", err)
	}

	filename := filepath.Join(dir, sanitizeFilename(req.Name)+".json")
	if err := os.WriteFile(filename, data, 0644); err != nil {
		return fmt.Errorf("failed to write request file: %w", err)
	}

	return nil
}

// DeleteRequest deletes a saved request
func DeleteRequest(name string) error {
	dir, err := GetRequestsDir()
	if err != nil {
		return err
	}

	filename := filepath.Join(dir, sanitizeFilename(name)+".json")
	if err := os.Remove(filename); err != nil {
		return fmt.Errorf("failed to delete request: %w", err)
	}

	return nil
}

// RenameRequest renames a saved request
func RenameRequest(oldName, newName string) error {
	req, err := LoadRequest(oldName)
	if err != nil {
		return err
	}

	req.Name = newName
	if err := SaveRequest(req); err != nil {
		return err
	}

	// Delete old file if names are different
	if sanitizeFilename(oldName) != sanitizeFilename(newName) {
		return DeleteRequest(oldName)
	}

	return nil
}

// sanitizeFilename creates a safe filename from a request name
func sanitizeFilename(name string) string {
	// Replace unsafe characters
	name = strings.ToLower(name)
	name = strings.ReplaceAll(name, " ", "-")
	name = strings.ReplaceAll(name, "/", "-")
	name = strings.ReplaceAll(name, "\\", "-")
	name = strings.ReplaceAll(name, ":", "-")
	name = strings.ReplaceAll(name, "*", "-")
	name = strings.ReplaceAll(name, "?", "-")
	name = strings.ReplaceAll(name, "\"", "-")
	name = strings.ReplaceAll(name, "<", "-")
	name = strings.ReplaceAll(name, ">", "-")
	name = strings.ReplaceAll(name, "|", "-")

	// Remove multiple dashes
	for strings.Contains(name, "--") {
		name = strings.ReplaceAll(name, "--", "-")
	}

	return strings.Trim(name, "-")
}

// CreateSampleRequests creates sample requests if none exist
func CreateSampleRequests() error {
	requests, err := ListRequests()
	if err != nil {
		return err
	}

	if len(requests) > 0 {
		return nil // Already have requests
	}

	samples := []SavedRequest{
		{
			Name: "User Created Event",
			Key:  "user-12345",
			Headers: []RequestHeader{
				{Key: "content-type", Value: "application/json"},
				{Key: "source", Value: "lazy-kafka"},
			},
			Body: json.RawMessage(`{
  "eventType": "user.created",
  "timestamp": "2024-01-15T10:30:00Z",
  "data": {
    "userId": "12345",
    "email": "user@example.com",
    "name": "John Doe"
  }
}`),
		},
		{
			Name: "Order Update",
			Key:  "order-67890",
			Headers: []RequestHeader{
				{Key: "content-type", Value: "application/json"},
			},
			Body: json.RawMessage(`{
  "eventType": "order.updated",
  "timestamp": "2024-01-15T11:00:00Z",
  "data": {
    "orderId": "67890",
    "status": "shipped",
    "carrier": "FedEx",
    "trackingNumber": "794644790132"
  }
}`),
		},
	}

	for _, req := range samples {
		if err := SaveRequest(&req); err != nil {
			return err
		}
	}

	return nil
}
