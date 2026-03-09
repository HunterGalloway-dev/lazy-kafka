package common

import (
	"bytes"
	"encoding/json"
	"strings"

	"github.com/charmbracelet/lipgloss"
)

// JSON syntax highlighting styles
var (
	jsonKeyStyle    = lipgloss.NewStyle().Foreground(lipgloss.Color("81"))  // Cyan
	jsonStringStyle = lipgloss.NewStyle().Foreground(lipgloss.Color("114")) // Green
	jsonNumberStyle = lipgloss.NewStyle().Foreground(lipgloss.Color("220")) // Yellow
	jsonBoolStyle   = lipgloss.NewStyle().Foreground(lipgloss.Color("170")) // Magenta
	jsonNullStyle   = lipgloss.NewStyle().Foreground(lipgloss.Color("203")) // Red
	jsonBraceStyle  = lipgloss.NewStyle().Foreground(lipgloss.Color("252")) // Light gray
)

// SyntaxHighlightJSON returns a syntax-highlighted version of JSON
func SyntaxHighlightJSON(input string) string {
	// First, try to pretty-print if it's valid JSON
	var prettyJSON bytes.Buffer
	if err := json.Indent(&prettyJSON, []byte(input), "", "  "); err == nil {
		input = prettyJSON.String()
	}

	var result strings.Builder
	inString := false
	inKey := false
	escaped := false
	var tokenStart int

	runes := []rune(input)
	for i := 0; i < len(runes); i++ {
		r := runes[i]

		if escaped {
			escaped = false
			continue
		}

		if r == '\\' && inString {
			escaped = true
			continue
		}

		if r == '"' {
			if !inString {
				// Start of string
				inString = true
				tokenStart = i
				// Check if this is a key (next non-whitespace after string end should be ':')
				inKey = isJSONKey(runes, i)
			} else {
				// End of string
				inString = false
				token := string(runes[tokenStart : i+1])
				if inKey {
					result.WriteString(jsonKeyStyle.Render(token))
				} else {
					result.WriteString(jsonStringStyle.Render(token))
				}
				inKey = false
				continue
			}
			continue
		}

		if inString {
			continue
		}

		// Handle numbers, booleans, null
		if isDigit(r) || r == '-' {
			// Number
			start := i
			for i < len(runes) && (isDigit(runes[i]) || runes[i] == '.' || runes[i] == '-' || runes[i] == '+' || runes[i] == 'e' || runes[i] == 'E') {
				i++
			}
			result.WriteString(jsonNumberStyle.Render(string(runes[start:i])))
			i-- // Back up one since loop will increment
			continue
		}

		if r == 't' && i+3 < len(runes) && string(runes[i:i+4]) == "true" {
			result.WriteString(jsonBoolStyle.Render("true"))
			i += 3
			continue
		}

		if r == 'f' && i+4 < len(runes) && string(runes[i:i+5]) == "false" {
			result.WriteString(jsonBoolStyle.Render("false"))
			i += 4
			continue
		}

		if r == 'n' && i+3 < len(runes) && string(runes[i:i+4]) == "null" {
			result.WriteString(jsonNullStyle.Render("null"))
			i += 3
			continue
		}

		// Braces and brackets
		if r == '{' || r == '}' || r == '[' || r == ']' {
			result.WriteString(jsonBraceStyle.Render(string(r)))
			continue
		}

		// Everything else (whitespace, colons, commas)
		result.WriteRune(r)
	}

	return result.String()
}

// isJSONKey checks if the string starting at position i is a JSON key
func isJSONKey(runes []rune, startQuote int) bool {
	// Find the closing quote
	inEscape := false
	for i := startQuote + 1; i < len(runes); i++ {
		if inEscape {
			inEscape = false
			continue
		}
		if runes[i] == '\\' {
			inEscape = true
			continue
		}
		if runes[i] == '"' {
			// Found closing quote, now look for ':'
			for j := i + 1; j < len(runes); j++ {
				if runes[j] == ' ' || runes[j] == '\t' || runes[j] == '\n' || runes[j] == '\r' {
					continue
				}
				return runes[j] == ':'
			}
			return false
		}
	}
	return false
}

func isDigit(r rune) bool {
	return r >= '0' && r <= '9'
}

// FormatJSONValue formats a JSON value with syntax highlighting
// If the input is not valid JSON, it returns the input unchanged
func FormatJSONValue(input string) string {
	if !json.Valid([]byte(input)) {
		return input
	}
	return SyntaxHighlightJSON(input)
}
