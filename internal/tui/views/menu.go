package views

import (
	"fmt"

	"github.com/charmbracelet/bubbles/key"
	tea "github.com/charmbracelet/bubbletea"
	"github.com/charmbracelet/lipgloss"
	"github.com/HunterGalloway-dev/lazy-kafka/internal/tui/common"
)

// MenuChoice represents a menu option
type MenuChoice int

const (
	MenuProducer MenuChoice = iota
	MenuConsumer
	MenuFetch
	MenuTopics
	MenuConsumerGroups
	MenuDisconnect
)

// MenuSelectedMsg is sent when a menu item is selected
type MenuSelectedMsg struct {
	Choice MenuChoice
}

// MenuView displays the main navigation menu
type MenuView struct {
	styles           common.Styles
	keys             common.KeyMap
	cursor           int
	items            []string
	brokerName       string
	bootstrapServers string
}

// NewMenuView creates a new menu view
func NewMenuView(styles common.Styles, keys common.KeyMap, brokerName, bootstrapServers string) MenuView {
	return MenuView{
		styles:           styles,
		keys:             keys,
		cursor:           0,
		brokerName:       brokerName,
		bootstrapServers: bootstrapServers,
		items: []string{
			"Producer - Send messages to topics",
			"Consumer - Read messages from topics",
			"Fetch - Get message by partition/offset",
			"Topics - View available topics",
			"Consumer Groups - View groups and lag",
			"Disconnect",
		},
	}
}

// Init initializes the view
func (v MenuView) Init() tea.Cmd {
	return nil
}

// Update handles messages
func (v MenuView) Update(msg tea.Msg) (MenuView, tea.Cmd) {
	switch msg := msg.(type) {
	case tea.KeyMsg:
		switch {
		case key.Matches(msg, v.keys.Up):
			if v.cursor > 0 {
				v.cursor--
			}
		case key.Matches(msg, v.keys.Down):
			if v.cursor < len(v.items)-1 {
				v.cursor++
			}
		case key.Matches(msg, v.keys.Enter):
			return v, func() tea.Msg {
				return MenuSelectedMsg{Choice: MenuChoice(v.cursor)}
			}
		}
	}
	return v, nil
}

// View renders the menu
func (v MenuView) View() string {
	var s string

	// Title
	title := v.styles.Title.Render("Lazy Kafka")
	s += title + "\n"

	// Connection info
	connText := v.bootstrapServers
	if v.brokerName != "" {
		connText = fmt.Sprintf("%s (%s)", v.brokerName, v.bootstrapServers)
	}
	connInfo := v.styles.StatusOK.Render("● Connected: " + connText)
	s += connInfo + "\n\n"

	// Menu items
	for i, item := range v.items {
		cursor := "  "
		style := v.styles.MenuItem
		if i == v.cursor {
			cursor = "▸ "
			style = v.styles.MenuItemActive
		}
		s += fmt.Sprintf("%s%s\n", cursor, style.Render(item))
	}

	// Help
	help := v.styles.Help.Render("↑/k: up • ↓/j: down • enter: select • q: quit")
	s += "\n" + help

	return lipgloss.NewStyle().Padding(1, 2).Render(s)
}

// BootstrapServers returns the bootstrap servers
func (v MenuView) BootstrapServers() string {
	return v.bootstrapServers
}
