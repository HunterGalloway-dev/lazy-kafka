package views

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	"github.com/charmbracelet/bubbles/key"
	"github.com/charmbracelet/bubbles/textinput"
	tea "github.com/charmbracelet/bubbletea"
	"github.com/charmbracelet/lipgloss"
	"github.com/HunterGalloway-dev/lazy-kafka/internal/config"
	"github.com/HunterGalloway-dev/lazy-kafka/internal/kafka"
	"github.com/HunterGalloway-dev/lazy-kafka/internal/tui/common"
)

// MessageFetchedMsg is sent when a message is fetched
type MessageFetchedMsg struct {
	Message *kafka.ConsumedMessage
}

// FetchView handles fetching messages by partition/offset
type FetchView struct {
	styles           common.Styles
	keys             common.KeyMap
	bootstrapServers string
	authConfig       *kafka.AuthConfig
	topic            string
	partitionInput   textinput.Model
	offsetInput      textinput.Model
	nameInput        textinput.Model
	focusIndex       int
	fetching         bool
	saving           bool
	message          *kafka.ConsumedMessage
	err              error
	width            int
	height           int
	showSaveDialog   bool
}

const (
	fetchFocusPartition = iota
	fetchFocusOffset
	fetchFocusFetch
	fetchFocusSave
)

// NewFetchView creates a new fetch view
func NewFetchView(styles common.Styles, keys common.KeyMap, bootstrapServers, topic string, authConfig *kafka.AuthConfig) FetchView {
	partitionInput := textinput.New()
	partitionInput.Placeholder = "0"
	partitionInput.CharLimit = 10
	partitionInput.Width = 10
	partitionInput.Focus()

	offsetInput := textinput.New()
	offsetInput.Placeholder = "0"
	offsetInput.CharLimit = 20
	offsetInput.Width = 20

	nameInput := textinput.New()
	nameInput.Placeholder = "request name"
	nameInput.CharLimit = 64
	nameInput.Width = 30

	return FetchView{
		styles:           styles,
		keys:             keys,
		bootstrapServers: bootstrapServers,
		authConfig:       authConfig,
		topic:            topic,
		partitionInput:   partitionInput,
		offsetInput:      offsetInput,
		nameInput:        nameInput,
		focusIndex:       fetchFocusPartition,
	}
}

// Init initializes the view
func (v FetchView) Init() tea.Cmd {
	return textinput.Blink
}

// Update handles messages
func (v FetchView) Update(msg tea.Msg) (FetchView, tea.Cmd) {
	var cmd tea.Cmd

	switch msg := msg.(type) {
	case tea.WindowSizeMsg:
		v.width = msg.Width
		v.height = msg.Height
		return v, nil

	case MessageFetchedMsg:
		v.fetching = false
		v.message = msg.Message
		v.err = nil
		return v, nil

	case RequestSavedMsg:
		v.saving = false
		v.showSaveDialog = false
		v.err = nil
		return v, nil

	case error:
		v.fetching = false
		v.saving = false
		v.err = msg
		return v, nil

	case tea.KeyMsg:
		// Handle save dialog
		if v.showSaveDialog {
			return v.updateSaveDialog(msg)
		}

		switch {
		case key.Matches(msg, v.keys.Tab):
			return v.handleTab()
		case key.Matches(msg, v.keys.ShiftTab):
			return v.handleShiftTab()
		case key.Matches(msg, v.keys.Enter):
			if v.focusIndex == fetchFocusFetch {
				return v.fetchMessage()
			}
			if v.focusIndex == fetchFocusSave && v.message != nil {
				v.showSaveDialog = true
				v.nameInput.SetValue("")
				v.nameInput.Focus()
				return v, nil
			}
		}

		// Only handle 's' shortcut when not in text input
		if msg.String() == "s" && v.message != nil && v.focusIndex != fetchFocusPartition && v.focusIndex != fetchFocusOffset {
			v.showSaveDialog = true
			v.nameInput.SetValue("")
			v.nameInput.Focus()
			return v, nil
		}
	}

	// Update focused input
	switch v.focusIndex {
	case fetchFocusPartition:
		v.partitionInput, cmd = v.partitionInput.Update(msg)
	case fetchFocusOffset:
		v.offsetInput, cmd = v.offsetInput.Update(msg)
	}

	return v, cmd
}

func (v FetchView) updateSaveDialog(msg tea.KeyMsg) (FetchView, tea.Cmd) {
	switch {
	case key.Matches(msg, v.keys.Esc):
		v.showSaveDialog = false
		v.updateFocus()
		return v, nil
	case key.Matches(msg, v.keys.Enter):
		name := strings.TrimSpace(v.nameInput.Value())
		if name == "" {
			v.err = fmt.Errorf("name cannot be empty")
			return v, nil
		}
		return v, v.saveMessage(name)
	}

	var cmd tea.Cmd
	v.nameInput, cmd = v.nameInput.Update(msg)
	return v, cmd
}

func (v FetchView) handleTab() (FetchView, tea.Cmd) {
	v.focusIndex++
	maxFocus := fetchFocusFetch
	if v.message != nil {
		maxFocus = fetchFocusSave
	}
	if v.focusIndex > maxFocus {
		v.focusIndex = fetchFocusPartition
	}
	v.updateFocus()
	return v, nil
}

func (v FetchView) handleShiftTab() (FetchView, tea.Cmd) {
	v.focusIndex--
	if v.focusIndex < 0 {
		if v.message != nil {
			v.focusIndex = fetchFocusSave
		} else {
			v.focusIndex = fetchFocusFetch
		}
	}
	v.updateFocus()
	return v, nil
}

func (v *FetchView) updateFocus() {
	v.partitionInput.Blur()
	v.offsetInput.Blur()

	switch v.focusIndex {
	case fetchFocusPartition:
		v.partitionInput.Focus()
	case fetchFocusOffset:
		v.offsetInput.Focus()
	}
}

func (v FetchView) fetchMessage() (FetchView, tea.Cmd) {
	partStr := v.partitionInput.Value()
	if partStr == "" {
		partStr = "0"
	}
	partition, err := strconv.ParseInt(partStr, 10, 32)
	if err != nil {
		v.err = fmt.Errorf("invalid partition: %s", partStr)
		return v, nil
	}

	offsetStr := v.offsetInput.Value()
	if offsetStr == "" {
		offsetStr = "0"
	}
	offset, err := strconv.ParseInt(offsetStr, 10, 64)
	if err != nil {
		v.err = fmt.Errorf("invalid offset: %s", offsetStr)
		return v, nil
	}

	v.fetching = true
	v.err = nil
	v.message = nil

	bootstrapServers := v.bootstrapServers
	topic := v.topic
	auth := v.authConfig

	cmd := func() tea.Msg {
		msg, err := kafka.FetchMessage(bootstrapServers, topic, int32(partition), offset, auth)
		if err != nil {
			return err
		}
		return MessageFetchedMsg{Message: msg}
	}

	return v, cmd
}

func (v FetchView) saveMessage(name string) tea.Cmd {
	if v.message == nil {
		return nil
	}

	// Convert to SavedRequest format
	var headers []config.RequestHeader
	for _, h := range v.message.Headers {
		headers = append(headers, config.RequestHeader{Key: h.Key, Value: h.Value})
	}

	// Try to format body as JSON
	body := v.message.Value
	var prettyBody bytes.Buffer
	if json.Valid([]byte(body)) {
		if err := json.Indent(&prettyBody, []byte(body), "", "  "); err == nil {
			body = prettyBody.String()
		}
	}

	req := &config.SavedRequest{
		Name:    name,
		Key:     v.message.Key,
		Headers: headers,
		Body:    json.RawMessage(body),
	}

	return func() tea.Msg {
		if err := config.SaveRequest(req); err != nil {
			return err
		}
		return RequestSavedMsg{}
	}
}

// View renders the fetch view
func (v FetchView) View() string {
	if v.showSaveDialog {
		return v.renderSaveDialog()
	}

	width := v.width
	if width < 80 {
		width = 80
	}
	height := v.height
	if height < 20 {
		height = 24
	}

	// Calculate column widths
	leftWidth := width / 3
	if leftWidth < 30 {
		leftWidth = 30
	}
	rightWidth := width - leftWidth - 4

	contentHeight := height - 5

	// Consistent label styles
	labelStyle := lipgloss.NewStyle().Foreground(lipgloss.Color("#6B7280"))
	labelFocusedStyle := lipgloss.NewStyle().Foreground(lipgloss.Color("#7C3AED")).Bold(true)
	buttonStyle := lipgloss.NewStyle().Foreground(lipgloss.Color("#E5E7EB")).Background(lipgloss.Color("#6B7280")).Padding(0, 2)
	buttonFocusedStyle := lipgloss.NewStyle().Foreground(lipgloss.Color("#FFFFFF")).Background(lipgloss.Color("#7C3AED")).Padding(0, 2)

	// === LEFT COLUMN ===
	var left strings.Builder

	// Partition input
	partLabel := "PARTITION"
	if v.focusIndex == fetchFocusPartition {
		partLabel = labelFocusedStyle.Render(partLabel)
	} else {
		partLabel = labelStyle.Render(partLabel)
	}
	left.WriteString(partLabel + "\n")
	left.WriteString(v.partitionInput.View() + "\n\n")

	// Offset input
	offsetLabel := "OFFSET"
	if v.focusIndex == fetchFocusOffset {
		offsetLabel = labelFocusedStyle.Render(offsetLabel)
	} else {
		offsetLabel = labelStyle.Render(offsetLabel)
	}
	left.WriteString(offsetLabel + "\n")
	left.WriteString(v.offsetInput.View() + "\n\n")

	// Fetch button
	fetchBtnStyle := buttonStyle
	if v.focusIndex == fetchFocusFetch {
		fetchBtnStyle = buttonFocusedStyle
	}
	fetchText := "Fetch"
	if v.fetching {
		fetchText = "Fetching..."
	}
	left.WriteString(fetchBtnStyle.Render(fetchText) + "\n\n")

	// Save button (only if message fetched)
	if v.message != nil {
		saveBtnStyle := buttonStyle
		if v.focusIndex == fetchFocusSave {
			saveBtnStyle = buttonFocusedStyle
		}
		left.WriteString(saveBtnStyle.Render("Save as Request") + "\n\n")
	}

	// Error display
	if v.err != nil {
		errMsg := fmt.Sprintf("%v", v.err)
		maxErrLen := leftWidth - 2
		if len(errMsg) > maxErrLen {
			errMsg = errMsg[:maxErrLen-3] + "..."
		}
		left.WriteString(v.styles.StatusError.Render(errMsg) + "\n")
	}

	// === RIGHT COLUMN (Message Preview) ===
	var right strings.Builder

	right.WriteString(labelStyle.Render("MESSAGE") + "\n")
	right.WriteString(strings.Repeat("─", rightWidth-2) + "\n")

	if v.message != nil {
		// Metadata
		right.WriteString(v.styles.MessageMeta.Render(fmt.Sprintf("Partition: %d  Offset: %d", v.message.Partition, v.message.Offset)) + "\n")
		right.WriteString(v.styles.MessageMeta.Render(fmt.Sprintf("Timestamp: %s", v.message.Timestamp.Format("2006-01-02 15:04:05"))) + "\n")

		if v.message.Key != "" {
			right.WriteString(v.styles.MessageKey.Render("Key: ") + v.message.Key + "\n")
		}

		// Headers
		if len(v.message.Headers) > 0 {
			right.WriteString(v.styles.MessageMeta.Render("Headers:") + "\n")
			for _, h := range v.message.Headers {
				right.WriteString(fmt.Sprintf("  %s: %s\n", h.Key, h.Value))
			}
		}

		right.WriteString("\n" + labelStyle.Render("BODY") + "\n")
		right.WriteString(strings.Repeat("─", rightWidth-2) + "\n")

		// Try to pretty-print JSON
		body := v.message.Value
		var prettyBody bytes.Buffer
		if json.Valid([]byte(body)) {
			if err := json.Indent(&prettyBody, []byte(body), "", "  "); err == nil {
				body = prettyBody.String()
			}
		}

		maxBodyLines := contentHeight - 12
		lines := strings.Split(body, "\n")
		for i, line := range lines {
			if i >= maxBodyLines {
				right.WriteString(v.styles.MessageMeta.Render("... (truncated)") + "\n")
				break
			}
			if len(line) > rightWidth-2 {
				line = line[:rightWidth-5] + "..."
			}
			right.WriteString(line + "\n")
		}
	} else if v.fetching {
		right.WriteString(v.styles.MessageMeta.Render("Fetching message...") + "\n")
	} else {
		right.WriteString(v.styles.MessageMeta.Render("Enter partition and offset, then press Fetch") + "\n")
	}

	// Style columns
	leftCol := lipgloss.NewStyle().
		Width(leftWidth).
		Height(contentHeight).
		Render(left.String())

	rightCol := lipgloss.NewStyle().
		Width(rightWidth).
		Height(contentHeight).
		PaddingLeft(1).
		BorderLeft(true).
		BorderStyle(lipgloss.NormalBorder()).
		BorderForeground(lipgloss.Color("241")).
		Render(right.String())

	columns := lipgloss.JoinHorizontal(lipgloss.Top, leftCol, rightCol)

	// === HEADER ===
	headerText := fmt.Sprintf(" %s  %s",
		v.styles.Title.Render("FETCH MESSAGE"),
		v.styles.MessageMeta.Render("Topic: "+v.topic),
	)
	header := headerText + strings.Repeat(" ", width-lipgloss.Width(headerText))

	// Help
	help := v.styles.Help.Render(" tab:next | enter:fetch/save | s:save | esc:back")

	// Build final output
	var output []string
	output = append(output, header)
	output = append(output, strings.Repeat("─", width))
	output = append(output, columns)
	output = append(output, help)

	return strings.Join(output, "\n")
}

func (v FetchView) renderSaveDialog() string {
	var s strings.Builder

	s.WriteString(v.styles.Title.Render("SAVE AS REQUEST") + "\n\n")
	s.WriteString("Enter a name for this request:\n\n")
	s.WriteString(v.nameInput.View() + "\n\n")
	s.WriteString(v.styles.Help.Render("enter: save | esc: cancel"))

	if v.err != nil {
		s.WriteString("\n\n" + v.styles.StatusError.Render(fmt.Sprintf("Error: %v", v.err)))
	}

	return lipgloss.NewStyle().Padding(2, 4).Render(s.String())
}
