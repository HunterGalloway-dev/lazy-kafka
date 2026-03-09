package common

import "github.com/charmbracelet/lipgloss"

// Color palette
var (
	primaryColor   = lipgloss.Color("#7C3AED") // Purple
	secondaryColor = lipgloss.Color("#10B981") // Green
	errorColor     = lipgloss.Color("#EF4444") // Red
	textColor      = lipgloss.Color("#E5E7EB") // Light gray
	mutedColor     = lipgloss.Color("#6B7280") // Gray
)

// Styles contains all application styles
type Styles struct {
	App              lipgloss.Style
	Title            lipgloss.Style
	Subtitle         lipgloss.Style
	MenuItem         lipgloss.Style
	MenuItemActive   lipgloss.Style
	Input            lipgloss.Style
	InputFocused     lipgloss.Style
	Button           lipgloss.Style
	ButtonFocused    lipgloss.Style
	StatusBar        lipgloss.Style
	StatusOK         lipgloss.Style
	StatusError      lipgloss.Style
	Message          lipgloss.Style
	MessageKey       lipgloss.Style
	MessageMeta      lipgloss.Style
	Help             lipgloss.Style
	Box              lipgloss.Style
	List             lipgloss.Style
	ListItem         lipgloss.Style
	ListItemSelected lipgloss.Style
}

// DefaultStyles returns the default application styles
func DefaultStyles() Styles {
	return Styles{
		App: lipgloss.NewStyle().
			Padding(1, 2),

		Title: lipgloss.NewStyle().
			Bold(true).
			Foreground(primaryColor).
			MarginBottom(1),

		Subtitle: lipgloss.NewStyle().
			Foreground(mutedColor).
			MarginBottom(1),

		MenuItem: lipgloss.NewStyle().
			Foreground(textColor).
			PaddingLeft(2),

		MenuItemActive: lipgloss.NewStyle().
			Foreground(primaryColor).
			Bold(true).
			PaddingLeft(2),

		Input: lipgloss.NewStyle().
			Border(lipgloss.RoundedBorder()).
			BorderForeground(mutedColor).
			Padding(0, 1),

		InputFocused: lipgloss.NewStyle().
			Border(lipgloss.RoundedBorder()).
			BorderForeground(primaryColor).
			Padding(0, 1),

		Button: lipgloss.NewStyle().
			Foreground(textColor).
			Background(mutedColor).
			Padding(0, 2).
			MarginTop(1),

		ButtonFocused: lipgloss.NewStyle().
			Foreground(lipgloss.Color("#FFFFFF")).
			Background(primaryColor).
			Padding(0, 2).
			MarginTop(1),

		StatusBar: lipgloss.NewStyle().
			Foreground(mutedColor).
			MarginTop(1),

		StatusOK: lipgloss.NewStyle().
			Foreground(secondaryColor),

		StatusError: lipgloss.NewStyle().
			Foreground(errorColor),

		Message: lipgloss.NewStyle().
			Border(lipgloss.RoundedBorder()).
			BorderForeground(mutedColor).
			Padding(0, 1).
			MarginBottom(1),

		MessageKey: lipgloss.NewStyle().
			Foreground(primaryColor).
			Bold(true),

		MessageMeta: lipgloss.NewStyle().
			Foreground(mutedColor).
			Italic(true),

		Help: lipgloss.NewStyle().
			Foreground(mutedColor).
			MarginTop(2),

		Box: lipgloss.NewStyle().
			Border(lipgloss.RoundedBorder()).
			BorderForeground(mutedColor).
			Padding(1, 2),

		List: lipgloss.NewStyle().
			MarginTop(1),

		ListItem: lipgloss.NewStyle().
			Foreground(textColor).
			PaddingLeft(2),

		ListItemSelected: lipgloss.NewStyle().
			Foreground(primaryColor).
			Bold(true).
			PaddingLeft(2),
	}
}
