package config

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"time"
)

// ExportedMessage represents a message exported to file
type ExportedMessage struct {
	Key       string          `json:"key"`
	Value     json.RawMessage `json:"value"`
	Partition int32           `json:"partition"`
	Offset    int64           `json:"offset"`
	Timestamp string          `json:"timestamp"`
	Headers   []ExportHeader  `json:"headers,omitempty"`
}

// ExportHeader represents an exported header
type ExportHeader struct {
	Key   string `json:"key"`
	Value string `json:"value"`
}

// GetExportsDir returns the path to the exports directory
func GetExportsDir() (string, error) {
	configDir, err := GetConfigDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(configDir, "exports"), nil
}

// ExportFilename generates an export filename for a topic
func ExportFilename(topic string) (string, error) {
	dir, err := GetExportsDir()
	if err != nil {
		return "", err
	}

	// Create directory if it doesn't exist
	if err := os.MkdirAll(dir, 0755); err != nil {
		return "", fmt.Errorf("failed to create exports directory: %w", err)
	}

	timestamp := time.Now().Format("2006-01-02-150405")
	filename := fmt.Sprintf("%s-%s.jsonl", sanitizeFilename(topic), timestamp)
	return filepath.Join(dir, filename), nil
}

// WriteExportLine appends a single JSONL line to the export file
func WriteExportLine(filepath string, msg ExportedMessage) error {
	f, err := os.OpenFile(filepath, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		return fmt.Errorf("failed to open export file: %w", err)
	}
	defer f.Close()

	data, err := json.Marshal(msg)
	if err != nil {
		return fmt.Errorf("failed to marshal message: %w", err)
	}

	if _, err := f.Write(append(data, '\n')); err != nil {
		return fmt.Errorf("failed to write to export file: %w", err)
	}

	return nil
}
