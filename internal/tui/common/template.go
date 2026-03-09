package common

import (
	"fmt"
	"math/rand"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
)

var templateRegex = regexp.MustCompile(`\{\{(\w+)(?::([^}]+))?\}\}`)

// TemplateVariables defines available template variables
var TemplateVariables = []struct {
	Name        string
	Description string
	Example     string
}{
	{"uuid", "Random UUID v4", "550e8400-e29b-41d4-a716-446655440000"},
	{"timestamp", "Unix timestamp (seconds)", "1709913600"},
	{"timestamp_ms", "Unix timestamp (milliseconds)", "1709913600000"},
	{"date", "Current date (YYYY-MM-DD)", "2024-03-08"},
	{"datetime", "ISO 8601 datetime", "2024-03-08T15:30:00Z"},
	{"time", "Current time (HH:MM:SS)", "15:30:00"},
	{"random", "Random number 0-999999", "428571"},
	{"random:N", "Random number 0 to N", "random:100 -> 42"},
}

// SubstituteTemplateVariables replaces template variables in a string
// Supported variables:
//   - {{uuid}} - Random UUID v4
//   - {{timestamp}} - Unix timestamp in seconds
//   - {{timestamp_ms}} - Unix timestamp in milliseconds
//   - {{date}} - Current date YYYY-MM-DD
//   - {{datetime}} - ISO 8601 datetime
//   - {{time}} - Current time HH:MM:SS
//   - {{random}} - Random number 0-999999
//   - {{random:N}} - Random number 0-N
func SubstituteTemplateVariables(input string) string {
	now := time.Now()

	return templateRegex.ReplaceAllStringFunc(input, func(match string) string {
		// Parse the match to get variable name and optional parameter
		parts := templateRegex.FindStringSubmatch(match)
		if len(parts) < 2 {
			return match
		}

		varName := strings.ToLower(parts[1])
		param := ""
		if len(parts) > 2 {
			param = parts[2]
		}

		switch varName {
		case "uuid":
			return uuid.New().String()
		case "timestamp":
			return strconv.FormatInt(now.Unix(), 10)
		case "timestamp_ms":
			return strconv.FormatInt(now.UnixMilli(), 10)
		case "date":
			return now.Format("2006-01-02")
		case "datetime":
			return now.Format(time.RFC3339)
		case "time":
			return now.Format("15:04:05")
		case "random":
			max := 1000000
			if param != "" {
				if n, err := strconv.Atoi(param); err == nil && n > 0 {
					max = n + 1
				}
			}
			return strconv.Itoa(rand.Intn(max))
		default:
			return match // Return unchanged if unknown variable
		}
	})
}

// GetTemplateVariablesHelp returns a formatted help string for template variables
func GetTemplateVariablesHelp() string {
	var lines []string
	lines = append(lines, "Available template variables:")
	for _, v := range TemplateVariables {
		lines = append(lines, fmt.Sprintf("  {{%s}} - %s", v.Name, v.Description))
	}
	return strings.Join(lines, "\n")
}
