package tui

import (
	"strings"

	"github.com/charmbracelet/bubbles/key"
	tea "github.com/charmbracelet/bubbletea"
	"github.com/charmbracelet/lipgloss"
	"github.com/HunterGalloway-dev/lazy-kafka/internal/kafka"
	"github.com/HunterGalloway-dev/lazy-kafka/internal/tui/common"
	"github.com/HunterGalloway-dev/lazy-kafka/internal/tui/views"
)

// ViewState represents the current view
type ViewState int

const (
	ViewConnect ViewState = iota
	ViewMenu
	ViewTopics
	ViewTopicsForProducer
	ViewTopicsForConsumer
	ViewTopicsForFetch
	ViewProducer
	ViewConsumer
	ViewFetch
	ViewConsumerGroups
)

// Model is the main application model
type Model struct {
	styles               common.Styles
	keys                 common.KeyMap
	state                ViewState
	width                int
	height               int
	bootstrapServers     string
	brokerName           string
	authConfig           *kafka.AuthConfig
	defaultConsumerGroup string
	showHelp             bool

	// Kafka clients
	client   *kafka.Client
	producer *kafka.Producer

	// Views
	connectView        views.ConnectView
	menuView           views.MenuView
	topicsView         views.TopicsView
	producerView       views.ProducerView
	consumerView       views.ConsumerView
	fetchView          views.FetchView
	consumerGroupsView views.ConsumerGroupsView

	// Selected values
	selectedTopic string
}

// New creates a new application model
func New() Model {
	styles := common.DefaultStyles()
	keys := common.DefaultKeyMap()

	return Model{
		styles:      styles,
		keys:        keys,
		state:       ViewConnect,
		connectView: views.NewConnectView(styles, keys),
	}
}

// Init initializes the application
func (m Model) Init() tea.Cmd {
	return m.connectView.Init()
}

// Update handles messages
func (m Model) Update(msg tea.Msg) (tea.Model, tea.Cmd) {
	var cmd tea.Cmd

	switch msg := msg.(type) {
	case tea.WindowSizeMsg:
		m.width = msg.Width
		m.height = msg.Height
		// Forward to active view
		switch m.state {
		case ViewConsumer:
			m.consumerView, cmd = m.consumerView.Update(msg)
			return m, cmd
		case ViewProducer:
			m.producerView, cmd = m.producerView.Update(msg)
			return m, cmd
		case ViewFetch:
			m.fetchView, cmd = m.fetchView.Update(msg)
			return m, cmd
		case ViewConsumerGroups:
			m.consumerGroupsView, cmd = m.consumerGroupsView.Update(msg)
			return m, cmd
		}
		return m, nil

	case tea.KeyMsg:
		// Help toggle - handle first
		if msg.String() == "?" {
			m.showHelp = !m.showHelp
			return m, nil
		}

		// Close help with any key if showing
		if m.showHelp {
			m.showHelp = false
			return m, nil
		}

		// Global quit handling
		if key.Matches(msg, m.keys.Quit) {
			// Don't quit if we're in an input field
			if m.state != ViewConnect && m.state != ViewProducer && m.state != ViewConsumer && m.state != ViewFetch && m.state != ViewConsumerGroups {
				return m, tea.Quit
			}
			// In connect view, check if input is empty
			if m.state == ViewConnect {
				return m, tea.Quit
			}
		}

		// Global escape handling - but let connect view handle its own ESC for form mode
		if key.Matches(msg, m.keys.Esc) && m.state != ViewConnect {
			return (&m).handleEscape()
		}
	}

	// Route to current view
	switch m.state {
	case ViewConnect:
		return m.updateConnect(msg)
	case ViewMenu:
		return m.updateMenu(msg)
	case ViewTopics, ViewTopicsForProducer, ViewTopicsForConsumer, ViewTopicsForFetch:
		return m.updateTopics(msg)
	case ViewProducer:
		return m.updateProducer(msg)
	case ViewConsumer:
		return m.updateConsumer(msg)
	case ViewFetch:
		return m.updateFetch(msg)
	case ViewConsumerGroups:
		return m.updateConsumerGroups(msg)
	}

	return m, cmd
}

func (m *Model) handleEscape() (tea.Model, tea.Cmd) {
	switch m.state {
	case ViewTopics, ViewTopicsForProducer, ViewTopicsForConsumer, ViewTopicsForFetch:
		m.state = ViewMenu
	case ViewProducer, ViewConsumer, ViewFetch, ViewConsumerGroups:
		// Close consumer if running
		if m.state == ViewConsumer {
			m.consumerView.Close()
		}
		m.state = ViewMenu
	case ViewMenu:
		// Disconnect
		m.cleanup()
		m.state = ViewConnect
		m.connectView = views.NewConnectView(m.styles, m.keys)
		return *m, m.connectView.Init()
	}
	return *m, nil
}

func (m Model) updateConnect(msg tea.Msg) (tea.Model, tea.Cmd) {
	var cmd tea.Cmd

	switch msg := msg.(type) {
	case views.ConnectedMsg:
		m.client = msg.Client
		m.producer = msg.Producer
		m.brokerName = msg.BrokerName
		m.bootstrapServers = m.connectView.BootstrapServers()
		m.authConfig = msg.AuthConfig
		m.defaultConsumerGroup = msg.DefaultConsumerGroup
		m.menuView = views.NewMenuView(m.styles, m.keys, m.brokerName, m.bootstrapServers)
		m.state = ViewMenu
		return m, m.menuView.Init()
	}

	m.connectView, cmd = m.connectView.Update(msg)
	return m, cmd
}

func (m Model) updateMenu(msg tea.Msg) (tea.Model, tea.Cmd) {
	var cmd tea.Cmd

	switch msg := msg.(type) {
	case views.MenuSelectedMsg:
		switch msg.Choice {
		case views.MenuProducer:
			m.topicsView = views.NewTopicsView(m.styles, m.keys, m.client, true, m.brokerName)
			m.state = ViewTopicsForProducer
			return m, m.topicsView.Init()
		case views.MenuConsumer:
			m.topicsView = views.NewTopicsView(m.styles, m.keys, m.client, true, m.brokerName)
			m.state = ViewTopicsForConsumer
			return m, m.topicsView.Init()
		case views.MenuFetch:
			m.topicsView = views.NewTopicsView(m.styles, m.keys, m.client, true, m.brokerName)
			m.state = ViewTopicsForFetch
			return m, m.topicsView.Init()
		case views.MenuTopics:
			m.topicsView = views.NewTopicsView(m.styles, m.keys, m.client, false, m.brokerName)
			m.state = ViewTopics
			return m, m.topicsView.Init()
		case views.MenuConsumerGroups:
			m.consumerGroupsView = views.NewConsumerGroupsView(m.styles, m.keys, m.client)
			m.consumerGroupsView, _ = m.consumerGroupsView.Update(tea.WindowSizeMsg{Width: m.width, Height: m.height})
			m.state = ViewConsumerGroups
			return m, m.consumerGroupsView.Init()
		case views.MenuDisconnect:
			m.cleanup()
			m.state = ViewConnect
			m.connectView = views.NewConnectView(m.styles, m.keys)
			return m, m.connectView.Init()
		}
	}

	m.menuView, cmd = m.menuView.Update(msg)
	return m, cmd
}

func (m Model) updateTopics(msg tea.Msg) (tea.Model, tea.Cmd) {
	var cmd tea.Cmd

	switch msg := msg.(type) {
	case views.TopicSelectedMsg:
		m.selectedTopic = msg.Topic
		if m.state == ViewTopicsForProducer {
			m.producerView = views.NewProducerView(m.styles, m.keys, m.producer, m.selectedTopic)
			// Send initial window size to producer
			m.producerView, _ = m.producerView.Update(tea.WindowSizeMsg{Width: m.width, Height: m.height})
			m.state = ViewProducer
			return m, m.producerView.Init()
		} else if m.state == ViewTopicsForConsumer {
			m.consumerView = views.NewConsumerView(m.styles, m.keys, m.bootstrapServers, m.selectedTopic, m.authConfig, m.defaultConsumerGroup)
			// Send initial window size to consumer
			m.consumerView, _ = m.consumerView.Update(tea.WindowSizeMsg{Width: m.width, Height: m.height})
			m.state = ViewConsumer
			return m, m.consumerView.Init()
		} else if m.state == ViewTopicsForFetch {
			m.fetchView = views.NewFetchView(m.styles, m.keys, m.bootstrapServers, m.selectedTopic, m.authConfig)
			// Send initial window size to fetch
			m.fetchView, _ = m.fetchView.Update(tea.WindowSizeMsg{Width: m.width, Height: m.height})
			m.state = ViewFetch
			return m, m.fetchView.Init()
		}
	}

	m.topicsView, cmd = m.topicsView.Update(msg)
	return m, cmd
}

func (m Model) updateProducer(msg tea.Msg) (tea.Model, tea.Cmd) {
	var cmd tea.Cmd
	m.producerView, cmd = m.producerView.Update(msg)
	return m, cmd
}

func (m Model) updateConsumer(msg tea.Msg) (tea.Model, tea.Cmd) {
	var cmd tea.Cmd
	m.consumerView, cmd = m.consumerView.Update(msg)
	return m, cmd
}

func (m Model) updateFetch(msg tea.Msg) (tea.Model, tea.Cmd) {
	var cmd tea.Cmd
	m.fetchView, cmd = m.fetchView.Update(msg)
	return m, cmd
}

func (m Model) updateConsumerGroups(msg tea.Msg) (tea.Model, tea.Cmd) {
	var cmd tea.Cmd
	m.consumerGroupsView, cmd = m.consumerGroupsView.Update(msg)
	return m, cmd
}

func (m *Model) cleanup() {
	if m.producer != nil {
		m.producer.Close()
		m.producer = nil
	}
	if m.client != nil {
		m.client.Close()
		m.client = nil
	}
}

// View renders the current view
func (m Model) View() string {
	if m.showHelp {
		return m.renderHelp()
	}

	var content string
	switch m.state {
	case ViewConnect:
		return m.connectView.View() // No breadcrumb for connect
	case ViewMenu:
		content = m.menuView.View()
	case ViewTopics, ViewTopicsForProducer, ViewTopicsForConsumer, ViewTopicsForFetch:
		content = m.topicsView.View()
	case ViewProducer:
		content = m.producerView.View()
	case ViewConsumer:
		content = m.consumerView.View()
	case ViewFetch:
		content = m.fetchView.View()
	case ViewConsumerGroups:
		content = m.consumerGroupsView.View()
	default:
		return "Unknown view"
	}

	// Add breadcrumb for non-connect views
	breadcrumb := m.renderBreadcrumb()
	if breadcrumb != "" {
		return breadcrumb + "\n" + content
	}
	return content
}

func (m Model) renderBreadcrumb() string {
	if m.state == ViewConnect {
		return ""
	}

	style := lipgloss.NewStyle().Foreground(lipgloss.Color("241"))
	separator := style.Render(" > ")
	activeStyle := lipgloss.NewStyle().Foreground(lipgloss.Color("86")).Bold(true)
	connectedStyle := lipgloss.NewStyle().Foreground(lipgloss.Color("46"))  // Green
	disconnectedStyle := lipgloss.NewStyle().Foreground(lipgloss.Color("196")) // Red

	var parts []string

	// Connection health indicator
	var healthIndicator string
	if m.client != nil && m.client.IsConnected() {
		healthIndicator = connectedStyle.Render("●")
	} else {
		healthIndicator = disconnectedStyle.Render("●")
	}
	parts = append(parts, healthIndicator)

	// Broker name (truncate if long)
	brokerDisplay := m.brokerName
	if brokerDisplay == "" {
		brokerDisplay = m.bootstrapServers
	}
	if len(brokerDisplay) > 20 {
		brokerDisplay = brokerDisplay[:17] + "..."
	}
	parts = append(parts, style.Render(brokerDisplay))

	switch m.state {
	case ViewMenu:
		parts = append(parts, activeStyle.Render("Menu"))
	case ViewTopics:
		parts = append(parts, activeStyle.Render("Topics"))
	case ViewTopicsForProducer:
		parts = append(parts, style.Render("Producer"))
		parts = append(parts, activeStyle.Render("Select Topic"))
	case ViewTopicsForConsumer:
		parts = append(parts, style.Render("Consumer"))
		parts = append(parts, activeStyle.Render("Select Topic"))
	case ViewTopicsForFetch:
		parts = append(parts, style.Render("Fetch"))
		parts = append(parts, activeStyle.Render("Select Topic"))
	case ViewProducer:
		parts = append(parts, style.Render("Producer"))
		parts = append(parts, activeStyle.Render(m.selectedTopic))
	case ViewConsumer:
		parts = append(parts, style.Render("Consumer"))
		parts = append(parts, activeStyle.Render(m.selectedTopic))
	case ViewFetch:
		parts = append(parts, style.Render("Fetch"))
		parts = append(parts, activeStyle.Render(m.selectedTopic))
	case ViewConsumerGroups:
		parts = append(parts, activeStyle.Render("Consumer Groups"))
	}

	// Add help hint
	helpHint := style.Render("  (? for help)")

	return strings.Join(parts, separator) + helpHint
}

func (m Model) renderHelp() string {
	titleStyle := lipgloss.NewStyle().Bold(true).Foreground(lipgloss.Color("86")).MarginBottom(1)
	sectionStyle := lipgloss.NewStyle().Bold(true).Foreground(lipgloss.Color("214")).MarginTop(1)
	keyStyle := lipgloss.NewStyle().Foreground(lipgloss.Color("229"))
	descStyle := lipgloss.NewStyle().Foreground(lipgloss.Color("252"))

	var s strings.Builder

	s.WriteString(titleStyle.Render("Lazy Kafka - Help") + "\n\n")

	// Global keys
	s.WriteString(sectionStyle.Render("Global Keys") + "\n")
	s.WriteString(keyStyle.Render("  ?        ") + descStyle.Render("Toggle this help screen") + "\n")
	s.WriteString(keyStyle.Render("  esc      ") + descStyle.Render("Go back / Cancel") + "\n")
	s.WriteString(keyStyle.Render("  q        ") + descStyle.Render("Quit application") + "\n")
	s.WriteString(keyStyle.Render("  tab      ") + descStyle.Render("Next field") + "\n")

	// Navigation
	s.WriteString(sectionStyle.Render("Navigation") + "\n")
	s.WriteString(keyStyle.Render("  j / down ") + descStyle.Render("Move down") + "\n")
	s.WriteString(keyStyle.Render("  k / up   ") + descStyle.Render("Move up") + "\n")
	s.WriteString(keyStyle.Render("  enter    ") + descStyle.Render("Select / Confirm") + "\n")
	s.WriteString(keyStyle.Render("  /        ") + descStyle.Render("Filter (topics, messages)") + "\n")

	// Producer
	s.WriteString(sectionStyle.Render("Producer") + "\n")
	s.WriteString(keyStyle.Render("  enter    ") + descStyle.Render("Send message") + "\n")
	s.WriteString(keyStyle.Render("  b        ") + descStyle.Render("Batch send (multiple messages)") + "\n")
	s.WriteString(keyStyle.Render("  s        ") + descStyle.Render("Save request") + "\n")
	s.WriteString(keyStyle.Render("  n        ") + descStyle.Render("New request") + "\n")
	s.WriteString(keyStyle.Render("  d        ") + descStyle.Render("Delete request") + "\n")

	// Consumer
	s.WriteString(sectionStyle.Render("Consumer") + "\n")
	s.WriteString(keyStyle.Render("  enter    ") + descStyle.Render("Open message detail view") + "\n")
	s.WriteString(keyStyle.Render("  p        ") + descStyle.Render("Pause/Resume consuming") + "\n")
	s.WriteString(keyStyle.Render("  c        ") + descStyle.Render("Clear messages") + "\n")
	s.WriteString(keyStyle.Render("  e        ") + descStyle.Render("Export messages to JSONL") + "\n")
	s.WriteString(keyStyle.Render("  y        ") + descStyle.Render("Copy last message to clipboard") + "\n")
	s.WriteString(keyStyle.Render("  g        ") + descStyle.Render("Go to top") + "\n")
	s.WriteString(keyStyle.Render("  G        ") + descStyle.Render("Go to bottom") + "\n")

	// Message Detail View
	s.WriteString(sectionStyle.Render("Message Detail View") + "\n")
	s.WriteString(keyStyle.Render("  j/k      ") + descStyle.Render("Previous/Next message") + "\n")
	s.WriteString(keyStyle.Render("  J/K      ") + descStyle.Render("Scroll within message") + "\n")
	s.WriteString(keyStyle.Render("  y        ") + descStyle.Render("Copy message to clipboard") + "\n")
	s.WriteString(keyStyle.Render("  esc      ") + descStyle.Render("Return to message list") + "\n")

	// Template Variables
	s.WriteString(sectionStyle.Render("Template Variables (Producer)") + "\n")
	s.WriteString(keyStyle.Render("  {{uuid}}        ") + descStyle.Render("Random UUID v4") + "\n")
	s.WriteString(keyStyle.Render("  {{timestamp}}   ") + descStyle.Render("Unix timestamp (seconds)") + "\n")
	s.WriteString(keyStyle.Render("  {{timestamp_ms}}") + descStyle.Render("Unix timestamp (milliseconds)") + "\n")
	s.WriteString(keyStyle.Render("  {{date}}        ") + descStyle.Render("Current date (YYYY-MM-DD)") + "\n")
	s.WriteString(keyStyle.Render("  {{datetime}}    ") + descStyle.Render("ISO 8601 datetime") + "\n")
	s.WriteString(keyStyle.Render("  {{random}}      ") + descStyle.Render("Random number 0-999999") + "\n")
	s.WriteString(keyStyle.Render("  {{random:N}}    ") + descStyle.Render("Random number 0 to N") + "\n")

	s.WriteString("\n" + descStyle.Render("Press any key to close help"))

	return lipgloss.NewStyle().Padding(1, 2).Render(s.String())
}
