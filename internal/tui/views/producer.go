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

// MessageSentMsg is sent when a message is successfully produced
type MessageSentMsg struct {
	Message *kafka.ProducedMessage
}

// BatchSentMsg is sent when a batch of messages is produced
type BatchSentMsg struct {
	Count    int
	Messages []*kafka.ProducedMessage
}

// RequestsLoadedMsg is sent when requests are loaded
type RequestsLoadedMsg struct {
	Requests []config.SavedRequest
}

// RequestSavedMsg is sent when a request is saved
type RequestSavedMsg struct{}

// HeaderPair represents a key-value header input pair
type HeaderPair struct {
	keyInput   textinput.Model
	valueInput textinput.Model
}

type producerMode int

const (
	modeNormal producerMode = iota
	modeNewRequest
	modeConfirmDelete
	modeBatchSend
)

// ProducerView handles message production
type ProducerView struct {
	styles        common.Styles
	keys          common.KeyMap
	producer      *kafka.Producer
	topic         string
	requests      []config.SavedRequest
	requestCursor int
	keyInput      textinput.Model
	nameInput     textinput.Model  // For new request name
	batchInput    textinput.Model  // For batch count
	headers       []HeaderPair
	headerFocus   int
	body          string // Current body content
	focusIndex    int
	mode          producerMode
	sending       bool
	loading       bool
	modified      bool // Track if current request has unsaved changes
	err           error
	sentMessages  []*kafka.ProducedMessage
	batchSent     int // Track messages sent in current batch
	batchTotal    int // Total messages to send in batch
	width         int
	height        int
}

const (
	focusRequestList = iota
	focusKeyInput
	focusHeaders
	focusSendButton
	focusSaveButton
	focusNewButton
	focusEditButton
	focusDeleteButton
)

func newHeaderPair() HeaderPair {
	keyIn := textinput.New()
	keyIn.Placeholder = "header key"
	keyIn.CharLimit = 128
	keyIn.Width = 18

	valIn := textinput.New()
	valIn.Placeholder = "value"
	valIn.CharLimit = 256
	valIn.Width = 18

	return HeaderPair{keyInput: keyIn, valueInput: valIn}
}

// NewProducerView creates a new producer view
func NewProducerView(styles common.Styles, keys common.KeyMap, producer *kafka.Producer, topic string) ProducerView {
	keyInput := textinput.New()
	keyInput.Placeholder = "message key (optional)"
	keyInput.CharLimit = 256
	keyInput.Width = 30

	nameInput := textinput.New()
	nameInput.Placeholder = "request name"
	nameInput.CharLimit = 64
	nameInput.Width = 30

	batchInput := textinput.New()
	batchInput.Placeholder = "count (e.g., 10)"
	batchInput.CharLimit = 6
	batchInput.Width = 20

	return ProducerView{
		styles:      styles,
		keys:        keys,
		producer:    producer,
		topic:       topic,
		requests:    []config.SavedRequest{},
		keyInput:    keyInput,
		nameInput:   nameInput,
		batchInput:  batchInput,
		headers:     []HeaderPair{newHeaderPair()},
		headerFocus: 0,
		focusIndex:  focusRequestList,
		mode:        modeNormal,
		loading:     true,
	}
}

// Init initializes the view
func (v ProducerView) Init() tea.Cmd {
	return tea.Batch(
		textinput.Blink,
		v.loadRequests(),
	)
}

func (v ProducerView) loadRequests() tea.Cmd {
	return func() tea.Msg {
		// Create sample requests if none exist
		if err := config.CreateSampleRequests(); err != nil {
			return err
		}

		requests, err := config.ListRequests()
		if err != nil {
			return err
		}
		return RequestsLoadedMsg{Requests: requests}
	}
}

// Update handles messages
func (v ProducerView) Update(msg tea.Msg) (ProducerView, tea.Cmd) {
	var cmd tea.Cmd

	switch msg := msg.(type) {
	case tea.WindowSizeMsg:
		v.width = msg.Width
		v.height = msg.Height
		return v, nil

	case RequestsLoadedMsg:
		v.loading = false
		v.requests = msg.Requests
		if len(v.requests) > 0 {
			v.loadRequestIntoForm(0)
		}

	case RequestSavedMsg:
		v.modified = false
		v.err = nil
		// Reload requests to refresh list
		return v, v.loadRequests()

	case MessageSentMsg:
		v.sending = false
		v.sentMessages = append(v.sentMessages, msg.Message)

	case BatchSentMsg:
		v.sending = false
		v.batchSent = msg.Count
		v.batchTotal = msg.Count
		v.sentMessages = append(v.sentMessages, msg.Messages...)

	case error:
		v.sending = false
		v.loading = false
		v.err = msg

	case tea.KeyMsg:
		// Handle mode-specific input first
		if v.mode == modeNewRequest {
			return v.updateNewRequestMode(msg)
		}
		if v.mode == modeConfirmDelete {
			return v.updateConfirmDeleteMode(msg)
		}
		if v.mode == modeBatchSend {
			return v.updateBatchSendMode(msg)
		}

		// Check if we're in a text input field
		inInputField := v.focusIndex == focusKeyInput || v.focusIndex == focusHeaders

		// Only handle single-letter shortcuts when NOT in an input field
		if !inInputField {
			// Reload requests with 'r'
			if msg.String() == "r" && v.focusIndex == focusRequestList {
				v.loading = true
				return v, v.loadRequests()
			}

			// Delete with 'd' when on request list
			if msg.String() == "d" && v.focusIndex == focusRequestList && len(v.requests) > 0 {
				v.mode = modeConfirmDelete
				return v, nil
			}

			// New request with 'n'
			if msg.String() == "n" {
				v.mode = modeNewRequest
				v.nameInput.SetValue("")
				v.nameInput.Focus()
				return v, nil
			}

			// Save with 's'
			if msg.String() == "s" {
				return v, v.saveCurrentRequest()
			}

			// Batch send with 'b'
			if msg.String() == "b" {
				if v.body == "" {
					v.err = fmt.Errorf("no message body")
					return v, nil
				}
				v.mode = modeBatchSend
				v.batchInput.SetValue("")
				v.batchInput.Focus()
				return v, nil
			}
		}

		switch {
		case key.Matches(msg, v.keys.Tab):
			return v.handleTab()
		case key.Matches(msg, v.keys.ShiftTab):
			return v.handleShiftTab()
		case key.Matches(msg, v.keys.Up):
			if v.focusIndex == focusRequestList && v.requestCursor > 0 {
				v.requestCursor--
				v.loadRequestIntoForm(v.requestCursor)
			}
			return v, nil
		case key.Matches(msg, v.keys.Down):
			if v.focusIndex == focusRequestList && v.requestCursor < len(v.requests)-1 {
				v.requestCursor++
				v.loadRequestIntoForm(v.requestCursor)
			}
			return v, nil
		case key.Matches(msg, v.keys.Enter):
			if v.focusIndex == focusSendButton {
				return v.sendMessage()
			}
		}
	}

	// Update focused input
	switch v.focusIndex {
	case focusKeyInput:
		oldVal := v.keyInput.Value()
		v.keyInput, cmd = v.keyInput.Update(msg)
		if v.keyInput.Value() != oldVal {
			v.modified = true
		}
	case focusHeaders:
		if len(v.headers) > 0 {
			pairIdx := v.headerFocus / 2
			isValue := v.headerFocus%2 == 1
			if pairIdx < len(v.headers) {
				if isValue {
					oldVal := v.headers[pairIdx].valueInput.Value()
					v.headers[pairIdx].valueInput, cmd = v.headers[pairIdx].valueInput.Update(msg)
					if v.headers[pairIdx].valueInput.Value() != oldVal {
						v.modified = true
					}
				} else {
					oldVal := v.headers[pairIdx].keyInput.Value()
					v.headers[pairIdx].keyInput, cmd = v.headers[pairIdx].keyInput.Update(msg)
					if v.headers[pairIdx].keyInput.Value() != oldVal {
						v.modified = true
					}
				}
				v.maybeAddHeaderPair()
			}
		}
	}

	return v, cmd
}

func (v ProducerView) updateNewRequestMode(msg tea.KeyMsg) (ProducerView, tea.Cmd) {
	switch {
	case key.Matches(msg, v.keys.Esc):
		v.mode = modeNormal
		return v, nil
	case key.Matches(msg, v.keys.Enter):
		name := strings.TrimSpace(v.nameInput.Value())
		if name == "" {
			v.err = fmt.Errorf("request name cannot be empty")
			return v, nil
		}
		// Create new request
		newReq := config.SavedRequest{
			Name: name,
			Body: json.RawMessage(`{"example": "value"}`),
		}
		if err := config.SaveRequest(&newReq); err != nil {
			v.err = err
			return v, nil
		}
		v.mode = modeNormal
		return v, v.loadRequests()
	}

	var cmd tea.Cmd
	v.nameInput, cmd = v.nameInput.Update(msg)
	return v, cmd
}

func (v ProducerView) updateConfirmDeleteMode(msg tea.KeyMsg) (ProducerView, tea.Cmd) {
	switch msg.String() {
	case "y", "Y":
		if len(v.requests) > 0 && v.requestCursor < len(v.requests) {
			req := v.requests[v.requestCursor]
			if err := config.DeleteRequest(req.Name); err != nil {
				v.err = err
			}
			v.mode = modeNormal
			if v.requestCursor > 0 {
				v.requestCursor--
			}
			return v, v.loadRequests()
		}
	case "n", "N", "esc":
		v.mode = modeNormal
	}
	return v, nil
}

func (v ProducerView) updateBatchSendMode(msg tea.KeyMsg) (ProducerView, tea.Cmd) {
	switch {
	case key.Matches(msg, v.keys.Esc):
		v.mode = modeNormal
		v.batchInput.Blur()
		return v, nil
	case key.Matches(msg, v.keys.Enter):
		countStr := strings.TrimSpace(v.batchInput.Value())
		count, err := strconv.Atoi(countStr)
		if err != nil || count <= 0 {
			v.err = fmt.Errorf("invalid count: enter a positive number")
			return v, nil
		}
		if count > 1000 {
			v.err = fmt.Errorf("max batch size is 1000")
			return v, nil
		}
		v.mode = modeNormal
		v.batchInput.Blur()
		return v.sendBatch(count)
	}

	var cmd tea.Cmd
	v.batchInput, cmd = v.batchInput.Update(msg)
	return v, cmd
}

func (v *ProducerView) loadRequestIntoForm(idx int) {
	if idx < 0 || idx >= len(v.requests) {
		return
	}

	req := v.requests[idx]
	v.keyInput.SetValue(req.Key)

	// Load headers
	v.headers = []HeaderPair{}
	for _, h := range req.Headers {
		pair := newHeaderPair()
		pair.keyInput.SetValue(h.Key)
		pair.valueInput.SetValue(h.Value)
		v.headers = append(v.headers, pair)
	}
	// Always have at least one empty pair
	v.headers = append(v.headers, newHeaderPair())
	v.headerFocus = 0

	// Load body
	var prettyBody bytes.Buffer
	if err := json.Indent(&prettyBody, req.Body, "", "  "); err == nil {
		v.body = prettyBody.String()
	} else {
		v.body = string(req.Body)
	}

	v.modified = false
}

func (v ProducerView) handleTab() (ProducerView, tea.Cmd) {
	if v.focusIndex == focusHeaders {
		v.headerFocus++
		maxFocus := len(v.headers) * 2
		if v.headerFocus >= maxFocus {
			v.headerFocus = 0
			v.focusIndex = focusSendButton
			v.updateFocus()
		} else {
			v.updateHeaderFocus()
		}
	} else {
		// Cycle through: RequestList -> Key -> Headers -> Send
		switch v.focusIndex {
		case focusRequestList:
			v.focusIndex = focusKeyInput
		case focusKeyInput:
			v.focusIndex = focusHeaders
			v.headerFocus = 0
		case focusSendButton:
			v.focusIndex = focusRequestList
		default:
			v.focusIndex = focusRequestList
		}
		v.updateFocus()
	}
	return v, nil
}

func (v ProducerView) handleShiftTab() (ProducerView, tea.Cmd) {
	if v.focusIndex == focusHeaders {
		v.headerFocus--
		if v.headerFocus < 0 {
			v.focusIndex = focusKeyInput
			v.headerFocus = 0
			v.updateFocus()
		} else {
			v.updateHeaderFocus()
		}
	} else {
		switch v.focusIndex {
		case focusRequestList:
			v.focusIndex = focusSendButton
		case focusKeyInput:
			v.focusIndex = focusRequestList
		case focusSendButton:
			v.focusIndex = focusHeaders
			v.headerFocus = len(v.headers)*2 - 1
			if v.headerFocus < 0 {
				v.headerFocus = 0
			}
		default:
			v.focusIndex = focusRequestList
		}
		v.updateFocus()
	}
	return v, nil
}

func (v *ProducerView) updateFocus() {
	v.keyInput.Blur()
	for i := range v.headers {
		v.headers[i].keyInput.Blur()
		v.headers[i].valueInput.Blur()
	}

	switch v.focusIndex {
	case focusKeyInput:
		v.keyInput.Focus()
	case focusHeaders:
		v.updateHeaderFocus()
	}
}

func (v *ProducerView) updateHeaderFocus() {
	for i := range v.headers {
		v.headers[i].keyInput.Blur()
		v.headers[i].valueInput.Blur()
	}

	if len(v.headers) > 0 {
		pairIdx := v.headerFocus / 2
		isValue := v.headerFocus%2 == 1
		if pairIdx < len(v.headers) {
			if isValue {
				v.headers[pairIdx].valueInput.Focus()
			} else {
				v.headers[pairIdx].keyInput.Focus()
			}
		}
	}
}

func (v *ProducerView) maybeAddHeaderPair() {
	v.cleanupEmptyHeaders()

	if len(v.headers) > 0 {
		last := v.headers[len(v.headers)-1]
		if last.keyInput.Value() != "" && last.valueInput.Value() != "" {
			v.headers = append(v.headers, newHeaderPair())
		}
	}
}

func (v *ProducerView) cleanupEmptyHeaders() {
	if len(v.headers) <= 1 {
		return
	}

	focusedPairIdx := v.headerFocus / 2
	isValue := v.headerFocus%2 == 1

	var newHeaders []HeaderPair
	newFocusedIdx := 0

	for i, pair := range v.headers {
		isEmpty := pair.keyInput.Value() == "" && pair.valueInput.Value() == ""
		isFocused := i == focusedPairIdx

		if !isEmpty || isFocused {
			if isFocused {
				newFocusedIdx = len(newHeaders)
			}
			newHeaders = append(newHeaders, pair)
		}
	}

	if len(newHeaders) == 0 {
		newHeaders = []HeaderPair{newHeaderPair()}
		newFocusedIdx = 0
	}

	v.headerFocus = newFocusedIdx * 2
	if isValue {
		v.headerFocus++
	}

	maxFocus := len(newHeaders)*2 - 1
	if maxFocus < 0 {
		maxFocus = 0
	}
	if v.headerFocus > maxFocus {
		v.headerFocus = maxFocus
	}

	v.headers = newHeaders
}

func (v *ProducerView) getHeaders() []kafka.Header {
	var headers []kafka.Header
	for _, pair := range v.headers {
		key := strings.TrimSpace(pair.keyInput.Value())
		value := strings.TrimSpace(pair.valueInput.Value())
		if key != "" && value != "" {
			headers = append(headers, kafka.Header{Key: key, Value: value})
		}
	}
	return headers
}

func (v ProducerView) sendMessage() (ProducerView, tea.Cmd) {
	if v.body == "" {
		v.err = fmt.Errorf("no message body")
		return v, nil
	}

	// Substitute template variables in key and body
	msgKey := common.SubstituteTemplateVariables(v.keyInput.Value())
	body := common.SubstituteTemplateVariables(v.body)

	// Validate JSON after substitution
	if !json.Valid([]byte(body)) {
		v.err = fmt.Errorf("invalid JSON body")
		return v, nil
	}

	headers := v.getHeaders()
	topic := v.topic
	producer := v.producer

	v.sending = true
	v.err = nil

	cmd := func() tea.Msg {
		msg, err := producer.Produce(topic, msgKey, body, headers)
		if err != nil {
			return err
		}
		return MessageSentMsg{Message: msg}
	}

	return v, cmd
}

func (v ProducerView) sendBatch(count int) (ProducerView, tea.Cmd) {
	if v.body == "" {
		v.err = fmt.Errorf("no message body")
		return v, nil
	}

	// Validate JSON template before sending
	testBody := common.SubstituteTemplateVariables(v.body)
	if !json.Valid([]byte(testBody)) {
		v.err = fmt.Errorf("invalid JSON body")
		return v, nil
	}

	headers := v.getHeaders()
	topic := v.topic
	producer := v.producer
	keyTemplate := v.keyInput.Value()
	bodyTemplate := v.body

	v.sending = true
	v.batchSent = 0
	v.batchTotal = count
	v.err = nil

	cmd := func() tea.Msg {
		var messages []*kafka.ProducedMessage
		for i := 0; i < count; i++ {
			// Each message gets fresh template substitution
			msgKey := common.SubstituteTemplateVariables(keyTemplate)
			body := common.SubstituteTemplateVariables(bodyTemplate)

			msg, err := producer.Produce(topic, msgKey, body, headers)
			if err != nil {
				return fmt.Errorf("batch send failed at message %d: %w", i+1, err)
			}
			messages = append(messages, msg)
		}
		return BatchSentMsg{Count: count, Messages: messages}
	}

	return v, cmd
}

func (v ProducerView) saveCurrentRequest() tea.Cmd {
	if len(v.requests) == 0 || v.requestCursor >= len(v.requests) {
		return nil
	}

	req := v.requests[v.requestCursor]

	// Update with current form values
	req.Key = v.keyInput.Value()

	// Collect headers
	var headers []config.RequestHeader
	for _, pair := range v.headers {
		key := strings.TrimSpace(pair.keyInput.Value())
		value := strings.TrimSpace(pair.valueInput.Value())
		if key != "" && value != "" {
			headers = append(headers, config.RequestHeader{Key: key, Value: value})
		}
	}
	req.Headers = headers

	// Compact the JSON body for storage
	var compactBody bytes.Buffer
	if err := json.Compact(&compactBody, []byte(v.body)); err == nil {
		req.Body = compactBody.Bytes()
	} else {
		req.Body = json.RawMessage(v.body)
	}

	return func() tea.Msg {
		if err := config.SaveRequest(&req); err != nil {
			return err
		}
		return RequestSavedMsg{}
	}
}


// View renders the producer view
func (v ProducerView) View() string {
	// Handle special modes
	if v.mode == modeNewRequest {
		return v.renderNewRequestMode()
	}
	if v.mode == modeConfirmDelete {
		return v.renderConfirmDeleteMode()
	}
	if v.mode == modeBatchSend {
		return v.renderBatchSendMode()
	}

	// Use full terminal dimensions
	width := v.width
	if width < 80 {
		width = 80
	}
	height := v.height
	if height < 20 {
		height = 24
	}

	// Calculate column widths based on terminal width
	leftWidth := width / 3
	if leftWidth < 30 {
		leftWidth = 30
	}
	rightWidth := width - leftWidth - 4 // Account for border and padding

	// Calculate available height for content
	// Header: 2 lines, Footer: 2 lines, Help: 1 line
	contentHeight := height - 5

	// Consistent styles (no margins to prevent shifting)
	labelStyle := lipgloss.NewStyle().Foreground(lipgloss.Color("#6B7280"))
	labelFocusedStyle := lipgloss.NewStyle().Foreground(lipgloss.Color("#7C3AED")).Bold(true)
	buttonStyle := lipgloss.NewStyle().Foreground(lipgloss.Color("#E5E7EB")).Background(lipgloss.Color("#6B7280")).Padding(0, 2)
	buttonFocusedStyle := lipgloss.NewStyle().Foreground(lipgloss.Color("#FFFFFF")).Background(lipgloss.Color("#7C3AED")).Padding(0, 2)

	// === LEFT COLUMN ===
	var left strings.Builder

	// Requests section
	reqLabel := "REQUESTS"
	if v.focusIndex == focusRequestList {
		reqLabel = labelFocusedStyle.Render(reqLabel)
	} else {
		reqLabel = labelStyle.Render(reqLabel)
	}
	left.WriteString(reqLabel + "\n")

	// Calculate how many requests we can show
	// Reserve: KEY (2 lines), HEADERS (headers+1), Send (1), spacing (2)
	reservedLines := 2 + len(v.headers) + 1 + 1 + 2
	maxVisibleRequests := contentHeight - reservedLines
	if maxVisibleRequests < 3 {
		maxVisibleRequests = 3
	}

	if v.loading {
		left.WriteString("  Loading...\n")
	} else if len(v.requests) == 0 {
		left.WriteString(v.styles.MessageMeta.Render("  No requests. Press 'n'") + "\n")
	} else {
		start := 0
		if v.requestCursor >= maxVisibleRequests {
			start = v.requestCursor - maxVisibleRequests + 1
		}
		end := start + maxVisibleRequests
		if end > len(v.requests) {
			end = len(v.requests)
		}

		for i := start; i < end; i++ {
			req := v.requests[i]
			cursor := "  "
			style := v.styles.ListItem
			if i == v.requestCursor {
				cursor = "> "
				style = v.styles.ListItemSelected
			}

			name := req.Name
			maxNameLen := leftWidth - 4
			if len(name) > maxNameLen {
				name = name[:maxNameLen-3] + "..."
			}
			left.WriteString(fmt.Sprintf("%s%s\n", cursor, style.Render(name)))
		}

		if len(v.requests) > maxVisibleRequests {
			left.WriteString(v.styles.MessageMeta.Render(fmt.Sprintf("  (%d total)", len(v.requests))) + "\n")
		}
	}

	left.WriteString("\n")

	// Key input
	keyLabel := "KEY"
	if v.focusIndex == focusKeyInput {
		keyLabel = labelFocusedStyle.Render(keyLabel)
	} else {
		keyLabel = labelStyle.Render(keyLabel)
	}
	left.WriteString(keyLabel + "\n")
	left.WriteString(v.keyInput.View() + "\n\n")

	// Headers section - horizontal layout
	headersLabel := "HEADERS"
	if v.focusIndex == focusHeaders {
		headersLabel = labelFocusedStyle.Render(headersLabel)
	} else {
		headersLabel = labelStyle.Render(headersLabel)
	}
	left.WriteString(headersLabel + "\n")

	for i, pair := range v.headers {
		keyStyle := v.styles.MessageMeta
		valStyle := v.styles.MessageMeta

		if v.focusIndex == focusHeaders {
			if v.headerFocus == i*2 {
				keyStyle = v.styles.MessageKey
			}
			if v.headerFocus == i*2+1 {
				valStyle = v.styles.MessageKey
			}
		}

		// Horizontal row: K:[input] V:[input]
		left.WriteString(fmt.Sprintf("%s%s %s%s\n",
			keyStyle.Render("K:"), pair.keyInput.View(),
			valStyle.Render("V:"), pair.valueInput.View()))
	}

	left.WriteString("\n")

	// Send button with modified indicator
	btnStyle := buttonStyle
	if v.focusIndex == focusSendButton {
		btnStyle = buttonFocusedStyle
	}
	sendText := "Send"
	if v.sending {
		sendText = "Sending..."
	}
	if v.modified {
		sendText += " *"
	}
	left.WriteString(btnStyle.Render(sendText) + "\n")

	// Error display
	if v.err != nil {
		errMsg := fmt.Sprintf("%v", v.err)
		maxErrLen := leftWidth - 2
		if len(errMsg) > maxErrLen {
			errMsg = errMsg[:maxErrLen-3] + "..."
		}
		left.WriteString(v.styles.StatusError.Render(errMsg) + "\n")
	}

	// === RIGHT COLUMN (Body Preview) ===
	var right strings.Builder

	right.WriteString(labelStyle.Render("BODY") + "\n")
	right.WriteString(strings.Repeat("─", rightWidth-2) + "\n")

	// Calculate max lines for body preview
	maxBodyLines := contentHeight - 5 // Reserve for header, separator, path info

	if v.body != "" {
		lines := strings.Split(v.body, "\n")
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
	} else {
		right.WriteString(v.styles.MessageMeta.Render("No body") + "\n")
	}

	// Show template variables hint and path to edit files
	right.WriteString("\n" + v.styles.MessageMeta.Render("Templates: {{uuid}} {{timestamp}} {{random:N}}") + "\n")
	right.WriteString(v.styles.MessageMeta.Render("Edit: ~/.config/lazy-kafka/requests/") + "\n")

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
		v.styles.Title.Render("PRODUCER"),
		v.styles.MessageMeta.Render("Topic: "+v.topic),
	)
	header := headerText + strings.Repeat(" ", width-lipgloss.Width(headerText))

	// === FOOTER ===
	var footerText string
	if v.batchTotal > 1 && len(v.sentMessages) > 0 {
		// Show batch completion summary
		footerText = fmt.Sprintf(" Batch sent: %d messages to %s",
			v.batchTotal,
			v.styles.MessageKey.Render(v.topic),
		)
	} else if len(v.sentMessages) > 0 {
		msg := v.sentMessages[len(v.sentMessages)-1]
		keyStr := "(no key)"
		if msg.Key != "" {
			keyStr = msg.Key
		}
		footerText = fmt.Sprintf(" Sent: %s → %s %s",
			v.styles.MessageKey.Render(keyStr),
			truncate(msg.Value, 30),
			v.styles.MessageMeta.Render(fmt.Sprintf("P:%d O:%d", msg.Partition, msg.Offset)),
		)
	}

	// Help
	help := v.styles.Help.Render(" tab:next | enter:send | b:batch | s:save | n:new | d:del | r:reload | esc:back")

	// Build final output
	var output []string
	output = append(output, header)
	output = append(output, strings.Repeat("─", width))
	output = append(output, columns)
	if footerText != "" {
		output = append(output, strings.Repeat("─", width))
		output = append(output, footerText)
	}
	output = append(output, help)

	return strings.Join(output, "\n")
}

func (v ProducerView) renderNewRequestMode() string {
	var s strings.Builder

	s.WriteString(v.styles.Title.Render("NEW REQUEST") + "\n\n")
	s.WriteString("Enter a name for the new request:\n\n")
	s.WriteString(v.nameInput.View() + "\n\n")
	s.WriteString(v.styles.Help.Render("enter: create | esc: cancel"))

	if v.err != nil {
		s.WriteString("\n\n" + v.styles.StatusError.Render(fmt.Sprintf("Error: %v", v.err)))
	}

	return lipgloss.NewStyle().Padding(2, 4).Render(s.String())
}

func (v ProducerView) renderConfirmDeleteMode() string {
	var s strings.Builder

	reqName := ""
	if len(v.requests) > 0 && v.requestCursor < len(v.requests) {
		reqName = v.requests[v.requestCursor].Name
	}

	s.WriteString(v.styles.Title.Render("DELETE REQUEST") + "\n\n")
	s.WriteString(fmt.Sprintf("Are you sure you want to delete '%s'?\n\n", reqName))
	s.WriteString(v.styles.Help.Render("y: yes, delete | n: cancel"))

	return lipgloss.NewStyle().Padding(2, 4).Render(s.String())
}

func (v ProducerView) renderBatchSendMode() string {
	var s strings.Builder

	s.WriteString(v.styles.Title.Render("BATCH SEND") + "\n\n")
	s.WriteString("How many messages to send?\n")
	s.WriteString(v.styles.MessageMeta.Render("(each message gets unique template values)") + "\n\n")
	s.WriteString(v.batchInput.View() + "\n\n")
	s.WriteString(v.styles.Help.Render("enter: send batch | esc: cancel"))

	if v.err != nil {
		s.WriteString("\n\n" + v.styles.StatusError.Render(fmt.Sprintf("Error: %v", v.err)))
	}

	return lipgloss.NewStyle().Padding(2, 4).Render(s.String())
}

func truncate(s string, max int) string {
	s = strings.ReplaceAll(s, "\n", " ")
	if len(s) <= max {
		return s
	}
	return s[:max-3] + "..."
}
