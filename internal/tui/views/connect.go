package views

import (
	"fmt"
	"strings"

	"github.com/charmbracelet/bubbles/key"
	"github.com/charmbracelet/bubbles/textinput"
	tea "github.com/charmbracelet/bubbletea"
	"github.com/charmbracelet/lipgloss"
	"github.com/HunterGalloway-dev/lazy-kafka/internal/config"
	"github.com/HunterGalloway-dev/lazy-kafka/internal/kafka"
	"github.com/HunterGalloway-dev/lazy-kafka/internal/tui/common"
)

type connectMode int

const (
	modeList connectMode = iota
	modeAdd
	modeEdit
)

var saslOptions = []config.SASLMechanism{
	config.SASLNone,
	config.SASLPlain,
	config.SASLSCRAM256,
	config.SASLSCRAM512,
}

// ConnectView handles the broker connection form
type ConnectView struct {
	styles             common.Styles
	keys               common.KeyMap
	config             *config.Config
	mode               connectMode
	cursor             int
	focusIndex         int
	nameInput          textinput.Model
	serverInput        textinput.Model
	usernameInput      textinput.Model
	passwordInput      textinput.Model
	consumerGroupInput textinput.Model
	saslIndex          int
	useTLS             bool
	connecting         bool
	err                error
	editingName        string
}

// ConnectedMsg is sent when connection succeeds
type ConnectedMsg struct {
	Client               *kafka.Client
	Producer             *kafka.Producer
	BrokerName           string
	AuthConfig           *kafka.AuthConfig
	DefaultConsumerGroup string
}

// NewConnectView creates a new connection view
func NewConnectView(styles common.Styles, keys common.KeyMap) ConnectView {
	cfg, err := config.Load()
	if err != nil {
		cfg = &config.Config{Brokers: []config.Broker{}}
	}

	nameInput := textinput.New()
	nameInput.Placeholder = "e.g., Local, Dev, Prod"
	nameInput.CharLimit = 50
	nameInput.Width = 40

	serverInput := textinput.New()
	serverInput.Placeholder = "localhost:9092"
	serverInput.CharLimit = 256
	serverInput.Width = 40

	usernameInput := textinput.New()
	usernameInput.Placeholder = "username (optional)"
	usernameInput.CharLimit = 128
	usernameInput.Width = 40

	passwordInput := textinput.New()
	passwordInput.Placeholder = "password (optional)"
	passwordInput.CharLimit = 256
	passwordInput.Width = 40
	passwordInput.EchoMode = textinput.EchoPassword
	passwordInput.EchoCharacter = '•'

	consumerGroupInput := textinput.New()
	consumerGroupInput.Placeholder = "my-consumer-group (optional)"
	consumerGroupInput.CharLimit = 256
	consumerGroupInput.Width = 40

	return ConnectView{
		styles:             styles,
		keys:               keys,
		config:             cfg,
		mode:               modeList,
		nameInput:          nameInput,
		serverInput:        serverInput,
		usernameInput:      usernameInput,
		passwordInput:      passwordInput,
		consumerGroupInput: consumerGroupInput,
	}
}

// Init initializes the view
func (v ConnectView) Init() tea.Cmd {
	return textinput.Blink
}

// Update handles messages
func (v ConnectView) Update(msg tea.Msg) (ConnectView, tea.Cmd) {
	var cmd tea.Cmd

	switch msg := msg.(type) {
	case ConnectedMsg:
		v.connecting = false
		v.config.LastUsedName = msg.BrokerName
		_ = v.config.Save()
	case error:
		v.connecting = false
		v.err = msg
	case tea.KeyMsg:
		switch v.mode {
		case modeList:
			return v.updateListMode(msg)
		case modeAdd, modeEdit:
			return v.updateFormMode(msg)
		}
	}

	return v, cmd
}

func (v ConnectView) updateListMode(msg tea.KeyMsg) (ConnectView, tea.Cmd) {
	totalItems := len(v.config.Brokers) + 1

	switch {
	case key.Matches(msg, v.keys.Esc):
		// Quit app from list mode
		return v, tea.Quit
	case key.Matches(msg, v.keys.Up):
		if v.cursor > 0 {
			v.cursor--
		}
	case key.Matches(msg, v.keys.Down):
		if v.cursor < totalItems-1 {
			v.cursor++
		}
	case key.Matches(msg, v.keys.Enter):
		if v.cursor == len(v.config.Brokers) {
			v.mode = modeAdd
			v.resetForm()
			return v, textinput.Blink
		}
		return v, v.connectToBroker(v.config.Brokers[v.cursor])
	case msg.String() == "e":
		if v.cursor < len(v.config.Brokers) {
			broker := v.config.Brokers[v.cursor]
			v.mode = modeEdit
			v.editingName = broker.Name
			v.loadBrokerIntoForm(broker)
			return v, textinput.Blink
		}
	case msg.String() == "d", msg.String() == "x":
		if v.cursor < len(v.config.Brokers) {
			v.config.RemoveBroker(v.config.Brokers[v.cursor].Name)
			_ = v.config.Save()
			if v.cursor >= len(v.config.Brokers) && v.cursor > 0 {
				v.cursor--
			}
		}
	}
	return v, nil
}

func (v *ConnectView) resetForm() {
	v.nameInput.SetValue("")
	v.serverInput.SetValue("")
	v.usernameInput.SetValue("")
	v.passwordInput.SetValue("")
	v.consumerGroupInput.SetValue("")
	v.saslIndex = 0
	v.useTLS = false
	v.focusIndex = 0
	v.nameInput.Focus()
	v.serverInput.Blur()
	v.usernameInput.Blur()
	v.passwordInput.Blur()
	v.consumerGroupInput.Blur()
	v.err = nil
}

func (v *ConnectView) loadBrokerIntoForm(broker config.Broker) {
	v.nameInput.SetValue(broker.Name)
	v.serverInput.SetValue(broker.BootstrapServers)
	v.usernameInput.SetValue(broker.Username)
	v.passwordInput.SetValue(broker.Password)
	v.consumerGroupInput.SetValue(broker.DefaultConsumerGroup)
	v.useTLS = broker.UseTLS

	v.saslIndex = 0
	for i, m := range saslOptions {
		if m == broker.SASLMechanism {
			v.saslIndex = i
			break
		}
	}

	v.focusIndex = 0
	v.nameInput.Focus()
	v.serverInput.Blur()
	v.usernameInput.Blur()
	v.passwordInput.Blur()
	v.consumerGroupInput.Blur()
	v.err = nil
}

func (v ConnectView) updateFormMode(msg tea.KeyMsg) (ConnectView, tea.Cmd) {
	var cmd tea.Cmd

	// Total focusable items: name(0), server(1), sasl(2), username(3), password(4), tls(5), consumerGroup(6), save(7)
	const maxFocus = 7

	switch {
	case key.Matches(msg, v.keys.Esc):
		v.mode = modeList
		v.err = nil
		return v, nil
	case key.Matches(msg, v.keys.Tab):
		v.focusIndex = (v.focusIndex + 1) % (maxFocus + 1)
		v.updateFormFocus()
		return v, nil
	case key.Matches(msg, v.keys.ShiftTab):
		v.focusIndex--
		if v.focusIndex < 0 {
			v.focusIndex = maxFocus
		}
		v.updateFormFocus()
		return v, nil
	case key.Matches(msg, v.keys.Enter):
		if v.focusIndex == 7 {
			return v.saveBroker()
		}
	case msg.String() == " ":
		// Toggle TLS with space
		if v.focusIndex == 5 {
			v.useTLS = !v.useTLS
			return v, nil
		}
	case msg.String() == "left", msg.String() == "h":
		// Navigate SASL options
		if v.focusIndex == 2 {
			if v.saslIndex > 0 {
				v.saslIndex--
			}
			return v, nil
		}
	case msg.String() == "right", msg.String() == "l":
		if v.focusIndex == 2 {
			if v.saslIndex < len(saslOptions)-1 {
				v.saslIndex++
			}
			return v, nil
		}
	}

	// Update focused input
	switch v.focusIndex {
	case 0:
		v.nameInput, cmd = v.nameInput.Update(msg)
	case 1:
		v.serverInput, cmd = v.serverInput.Update(msg)
	case 3:
		v.usernameInput, cmd = v.usernameInput.Update(msg)
	case 4:
		v.passwordInput, cmd = v.passwordInput.Update(msg)
	case 6:
		v.consumerGroupInput, cmd = v.consumerGroupInput.Update(msg)
	}

	return v, cmd
}

func (v *ConnectView) updateFormFocus() {
	v.nameInput.Blur()
	v.serverInput.Blur()
	v.usernameInput.Blur()
	v.passwordInput.Blur()
	v.consumerGroupInput.Blur()

	switch v.focusIndex {
	case 0:
		v.nameInput.Focus()
	case 1:
		v.serverInput.Focus()
	case 3:
		v.usernameInput.Focus()
	case 4:
		v.passwordInput.Focus()
	case 6:
		v.consumerGroupInput.Focus()
	}
}

func (v ConnectView) saveBroker() (ConnectView, tea.Cmd) {
	name := v.nameInput.Value()
	servers := v.serverInput.Value()

	if name == "" {
		v.err = fmt.Errorf("name is required")
		return v, nil
	}
	if servers == "" {
		servers = "localhost:9092"
	}

	if v.mode == modeEdit && v.editingName != name {
		v.config.RemoveBroker(v.editingName)
	}

	broker := config.Broker{
		Name:                 name,
		BootstrapServers:     servers,
		SASLMechanism:        saslOptions[v.saslIndex],
		Username:             v.usernameInput.Value(),
		Password:             v.passwordInput.Value(),
		UseTLS:               v.useTLS,
		DefaultConsumerGroup: v.consumerGroupInput.Value(),
	}
	v.config.AddBroker(broker)

	if err := v.config.Save(); err != nil {
		v.err = err
		return v, nil
	}

	v.mode = modeList
	v.err = nil

	for i, b := range v.config.Brokers {
		if b.Name == name {
			v.cursor = i
			break
		}
	}

	return v, nil
}

func (v ConnectView) connectToBroker(broker config.Broker) tea.Cmd {
	v.connecting = true
	v.err = nil

	return func() tea.Msg {
		var auth *kafka.AuthConfig
		if broker.HasAuth() {
			auth = &kafka.AuthConfig{
				SASLMechanism: string(broker.SASLMechanism),
				Username:      broker.Username,
				Password:      broker.Password,
				UseTLS:        broker.UseTLS,
			}
		} else if broker.UseTLS {
			auth = &kafka.AuthConfig{UseTLS: true}
		}

		client, err := kafka.NewClientWithAuth(broker.BootstrapServers, auth)
		if err != nil {
			return err
		}

		producer, err := kafka.NewProducerWithAuth(broker.BootstrapServers, auth)
		if err != nil {
			client.Close()
			return err
		}

		return ConnectedMsg{
			Client:               client,
			Producer:             producer,
			BrokerName:           broker.Name,
			AuthConfig:           auth,
			DefaultConsumerGroup: broker.DefaultConsumerGroup,
		}
	}
}

// View renders the view
func (v ConnectView) View() string {
	switch v.mode {
	case modeAdd, modeEdit:
		return v.renderForm()
	default:
		return v.renderList()
	}
}

func (v ConnectView) renderList() string {
	var s strings.Builder

	title := v.styles.Title.Render("Lazy Kafka")
	s.WriteString(title + "\n")
	s.WriteString(v.styles.Subtitle.Render("Select a broker to connect") + "\n\n")

	for i, broker := range v.config.Brokers {
		cursor := "  "
		style := v.styles.ListItem
		if i == v.cursor {
			cursor = "▸ "
			style = v.styles.ListItemSelected
		}

		authIndicator := ""
		if broker.HasAuth() {
			authIndicator = " 🔐"
		} else if broker.UseTLS {
			authIndicator = " 🔒"
		}

		line := fmt.Sprintf("%s  %s%s", broker.Name, v.styles.MessageMeta.Render(broker.BootstrapServers), authIndicator)
		s.WriteString(fmt.Sprintf("%s%s\n", cursor, style.Render(line)))
	}

	addCursor := "  "
	addStyle := v.styles.ListItem
	if v.cursor == len(v.config.Brokers) {
		addCursor = "▸ "
		addStyle = v.styles.ListItemSelected
	}
	s.WriteString(fmt.Sprintf("\n%s%s\n", addCursor, addStyle.Render("+ Add new broker")))

	if v.err != nil {
		s.WriteString("\n" + v.styles.StatusError.Render(fmt.Sprintf("Error: %v", v.err)))
	}

	if v.connecting {
		s.WriteString("\n" + v.styles.StatusOK.Render("Connecting..."))
	}

	helpText := "↑/k: up • ↓/j: down • enter: connect • e: edit • d: delete • q: quit"
	if len(v.config.Brokers) == 0 {
		helpText = "enter: add broker • q: quit"
	}
	help := v.styles.Help.Render(helpText)
	s.WriteString("\n\n" + help)

	return lipgloss.NewStyle().Padding(1, 2).Render(s.String())
}

func (v ConnectView) renderForm() string {
	var s strings.Builder

	titleText := "Add New Broker"
	if v.mode == modeEdit {
		titleText = "Edit Broker"
	}
	title := v.styles.Title.Render(titleText)
	s.WriteString(title + "\n\n")

	// Name input (focus 0)
	nameStyle := v.styles.Input
	if v.focusIndex == 0 {
		nameStyle = v.styles.InputFocused
	}
	s.WriteString("Name:\n")
	s.WriteString(nameStyle.Render(v.nameInput.View()) + "\n\n")

	// Server input (focus 1)
	serverStyle := v.styles.Input
	if v.focusIndex == 1 {
		serverStyle = v.styles.InputFocused
	}
	s.WriteString("Bootstrap Servers:\n")
	s.WriteString(serverStyle.Render(v.serverInput.View()) + "\n\n")

	// SASL Mechanism selector (focus 2)
	s.WriteString("SASL Mechanism:\n")
	saslStyle := v.styles.Input
	if v.focusIndex == 2 {
		saslStyle = v.styles.InputFocused
	}
	saslDisplay := formatSASLOption(saslOptions[v.saslIndex])
	s.WriteString(saslStyle.Render(fmt.Sprintf("◀ %s ▶", saslDisplay)) + "\n\n")

	// Username input (focus 3)
	userStyle := v.styles.Input
	if v.focusIndex == 3 {
		userStyle = v.styles.InputFocused
	}
	s.WriteString("Username:\n")
	s.WriteString(userStyle.Render(v.usernameInput.View()) + "\n\n")

	// Password input (focus 4)
	passStyle := v.styles.Input
	if v.focusIndex == 4 {
		passStyle = v.styles.InputFocused
	}
	s.WriteString("Password:\n")
	s.WriteString(passStyle.Render(v.passwordInput.View()) + "\n\n")

	// TLS toggle (focus 5)
	tlsStyle := v.styles.Input
	if v.focusIndex == 5 {
		tlsStyle = v.styles.InputFocused
	}
	tlsCheck := "[ ]"
	if v.useTLS {
		tlsCheck = "[✓]"
	}
	s.WriteString("Use TLS:\n")
	s.WriteString(tlsStyle.Render(tlsCheck+" Enable TLS/SSL") + "\n\n")

	// Consumer group input (focus 6)
	cgStyle := v.styles.Input
	if v.focusIndex == 6 {
		cgStyle = v.styles.InputFocused
	}
	s.WriteString("Default Consumer Group:\n")
	s.WriteString(cgStyle.Render(v.consumerGroupInput.View()) + "\n\n")

	// Save button (focus 7)
	buttonStyle := v.styles.Button
	if v.focusIndex == 7 {
		buttonStyle = v.styles.ButtonFocused
	}
	s.WriteString(buttonStyle.Render("Save") + "\n")

	if v.err != nil {
		s.WriteString("\n" + v.styles.StatusError.Render(fmt.Sprintf("Error: %v", v.err)))
	}

	help := v.styles.Help.Render("tab: next • ←/→: change option • space: toggle • enter: save • esc: cancel")
	s.WriteString("\n" + help)

	return lipgloss.NewStyle().Padding(1, 2).Render(s.String())
}

func formatSASLOption(m config.SASLMechanism) string {
	switch m {
	case config.SASLNone:
		return "None"
	case config.SASLPlain:
		return "PLAIN"
	case config.SASLSCRAM256:
		return "SCRAM-SHA-256"
	case config.SASLSCRAM512:
		return "SCRAM-SHA-512"
	default:
		return string(m)
	}
}

// BootstrapServers returns the bootstrap servers of the selected broker
func (v ConnectView) BootstrapServers() string {
	if v.cursor < len(v.config.Brokers) {
		return v.config.Brokers[v.cursor].BootstrapServers
	}
	return "localhost:9092"
}

// SelectedBrokerName returns the name of the selected broker
func (v ConnectView) SelectedBrokerName() string {
	if v.cursor < len(v.config.Brokers) {
		return v.config.Brokers[v.cursor].Name
	}
	return ""
}
