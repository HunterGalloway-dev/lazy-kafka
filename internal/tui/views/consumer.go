package views

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/charmbracelet/bubbles/key"
	"github.com/charmbracelet/bubbles/textinput"
	tea "github.com/charmbracelet/bubbletea"
	"github.com/charmbracelet/lipgloss"
	"github.com/HunterGalloway-dev/lazy-kafka/internal/config"
	"github.com/HunterGalloway-dev/lazy-kafka/internal/kafka"
	"github.com/HunterGalloway-dev/lazy-kafka/internal/tui/common"
)

// ConsumerStartedMsg is sent when consumer starts
type ConsumerStartedMsg struct {
	Consumer *kafka.Consumer
	MsgChan  <-chan kafka.ConsumedMessage
	ErrChan  <-chan error
}

// ConsumerStoppedMsg is sent when consumer stops
type ConsumerStoppedMsg struct{}

// NewMessageMsg wraps a consumed message for the TUI
type NewMessageMsg struct {
	Message kafka.ConsumedMessage
}

// ConsumerErrorMsg wraps a consumer error
type ConsumerErrorMsg struct {
	Err error
}

// TickMsg triggers polling for new messages
type TickMsg struct{}

// ExportCompleteMsg is sent when export is done
type ExportCompleteMsg struct {
	FilePath string
	Count    int
	Err      error
}

// clearExportStatusMsg clears the export status message
type clearExportStatusMsg struct{}

// clearCopyStatusMsg clears the copy status message
type clearCopyStatusMsg struct{}

type consumerState int

const (
	stateSetup consumerState = iota
	stateConsuming
	stateDetail // viewing a single message in detail
)

type offsetOption int

const (
	offsetEarliest offsetOption = iota
	offsetLatest
)

// ConsumerView handles message consumption
type ConsumerView struct {
	styles           common.Styles
	keys             common.KeyMap
	bootstrapServers string
	authConfig       *kafka.AuthConfig
	topic            string
	groupIDInput     textinput.Model
	filterInput      textinput.Model
	consumer         *kafka.Consumer
	state            consumerState
	messages         []kafka.ConsumedMessage
	autoScroll       bool
	paused           bool
	filtering        bool   // true when filter input is focused
	filterQuery      string
	exportStatus     string // temporary status message for export
	copyStatus       string // temporary status message for clipboard copy
	err              error
	ctx              context.Context
	cancel           context.CancelFunc
	msgChan          <-chan kafka.ConsumedMessage
	errChan          <-chan error
	width            int
	height           int
	scrollOffset     int
	offsetOption     offsetOption
	focusIndex       int // 0=group, 1=offset, 2=start button
	cursorIdx        int // cursor index into filtered messages (list and detail view)
	detailScroll     int // scroll offset within detail view
}

// NewConsumerView creates a new consumer view
func NewConsumerView(styles common.Styles, keys common.KeyMap, bootstrapServers, topic string, auth *kafka.AuthConfig, defaultConsumerGroup string) ConsumerView {
	groupInput := textinput.New()
	groupInput.Placeholder = "my-consumer-group"
	groupInput.CharLimit = 256
	groupInput.Width = 40
	groupInput.Focus()
	if defaultConsumerGroup != "" {
		groupInput.SetValue(defaultConsumerGroup)
	}

	filterInput := textinput.New()
	filterInput.Placeholder = "key:, value:, header:, or search all..."
	filterInput.CharLimit = 256
	filterInput.Width = 50

	return ConsumerView{
		styles:           styles,
		keys:             keys,
		bootstrapServers: bootstrapServers,
		authConfig:       auth,
		topic:            topic,
		groupIDInput:     groupInput,
		filterInput:      filterInput,
		state:            stateSetup,
		autoScroll:       true,
		messages:         []kafka.ConsumedMessage{},
		width:            80,
		height:           24,
		offsetOption:     offsetLatest,
		focusIndex:       0,
	}
}

// Init initializes the view
func (v ConsumerView) Init() tea.Cmd {
	return textinput.Blink
}

// Update handles messages
func (v ConsumerView) Update(msg tea.Msg) (ConsumerView, tea.Cmd) {
	switch msg := msg.(type) {
	case tea.WindowSizeMsg:
		if msg.Width > 0 {
			v.width = msg.Width
		}
		if msg.Height > 0 {
			v.height = msg.Height
		}
		return v, nil

	case ConsumerStartedMsg:
		v.state = stateConsuming
		v.consumer = msg.Consumer
		v.msgChan = msg.MsgChan
		v.errChan = msg.ErrChan
		return v, v.tick()

	case ConsumerStoppedMsg:
		v.state = stateSetup
		v.consumer = nil
		v.msgChan = nil
		v.errChan = nil
		return v, nil

	case TickMsg:
		if v.state != stateConsuming {
			return v, nil
		}
		// Poll for messages non-blocking
		v.pollMessages()
		return v, v.tick()

	case NewMessageMsg:
		v.messages = append(v.messages, msg.Message)
		if len(v.messages) > 1000 {
			v.messages = v.messages[len(v.messages)-1000:]
		}
		if v.autoScroll {
			v.scrollToBottom()
		}
		return v, nil

	case ConsumerErrorMsg:
		v.err = msg.Err
		return v, nil

	case ExportCompleteMsg:
		if msg.Err != nil {
			v.exportStatus = fmt.Sprintf("Export failed: %v", msg.Err)
		} else {
			v.exportStatus = fmt.Sprintf("Exported %d messages to %s", msg.Count, msg.FilePath)
		}
		// Clear status after 5 seconds
		return v, tea.Tick(5*time.Second, func(t time.Time) tea.Msg {
			return clearExportStatusMsg{}
		})

	case clearExportStatusMsg:
		v.exportStatus = ""
		return v, nil

	case clearCopyStatusMsg:
		v.copyStatus = ""
		return v, nil

	case error:
		v.err = msg
		v.state = stateSetup
		return v, nil

	case tea.MouseMsg:
		switch msg.Button {
		case tea.MouseButtonWheelUp:
			return v.scrollViewport(-3)
		case tea.MouseButtonWheelDown:
			return v.scrollViewport(3)
		}
		return v, nil

	case tea.KeyMsg:
		if v.state == stateSetup {
			return v.updateSetup(msg)
		}
		if v.state == stateDetail {
			return v.updateDetail(msg)
		}
		return v.updateConsuming(msg)
	}

	return v, nil
}

func (v *ConsumerView) pollMessages() {
	if v.msgChan == nil || v.paused {
		return
	}

	added := false
	for {
		select {
		case msg, ok := <-v.msgChan:
			if !ok {
				goto done
			}
			v.messages = append(v.messages, msg)
			if len(v.messages) > 1000 {
				v.messages = v.messages[len(v.messages)-1000:]
			}
			added = true
		case err, ok := <-v.errChan:
			if ok && err != nil {
				v.err = err
			}
			goto done
		default:
			goto done
		}
	}
done:
	if added && v.autoScroll {
		v.scrollToBottom()
	}
}

func (v *ConsumerView) scrollToBottom() {
	visibleLines := v.getVisibleLineCount()
	totalLines := v.getTotalContentLines()
	if totalLines > visibleLines {
		v.scrollOffset = totalLines - visibleLines
	} else {
		v.scrollOffset = 0
	}
	filtered := v.getFilteredMessages()
	if len(filtered) > 0 {
		v.cursorIdx = len(filtered) - 1
	}
}

// ensureSelectedVisible scrolls so the cursor message is within the visible area.
func (v *ConsumerView) ensureSelectedVisible() {
	filtered := v.getFilteredMessages()
	if len(filtered) == 0 || v.cursorIdx >= len(filtered) {
		return
	}
	// Find the start line of the cursor message.
	startLine := 0
	for i := 0; i < v.cursorIdx; i++ {
		startLine += v.countMessageLines(filtered[i])
	}
	endLine := startLine + v.countMessageLines(filtered[v.cursorIdx])

	visibleLines := v.getVisibleLineCount()
	if startLine < v.scrollOffset {
		v.scrollOffset = startLine
	}
	if endLine > v.scrollOffset+visibleLines {
		v.scrollOffset = endLine - visibleLines
	}
}

// scrollViewport moves the viewport by delta lines, used for mouse wheel and trackpad.
// In list view it also moves the cursor to the topmost visible message.
// In detail view it scrolls the message content.
func (v ConsumerView) scrollViewport(delta int) (ConsumerView, tea.Cmd) {
	if v.state == stateDetail {
		v.detailScroll += delta
		if v.detailScroll < 0 {
			v.detailScroll = 0
		}
		return v, nil
	}
	if v.state != stateConsuming {
		return v, nil
	}
	v.autoScroll = false
	visibleLines := v.getVisibleLineCount()
	totalLines := v.getTotalContentLines()
	maxScroll := totalLines - visibleLines
	if maxScroll < 0 {
		maxScroll = 0
	}
	v.scrollOffset += delta
	if v.scrollOffset < 0 {
		v.scrollOffset = 0
	}
	if v.scrollOffset > maxScroll {
		v.scrollOffset = maxScroll
	}
	// Snap cursor to the topmost message visible in the new viewport position.
	v.cursorIdx = v.msgIndexAtLine(v.scrollOffset)
	return v, nil
}

// msgIndexAtLine returns the index of the message that contains the given line.
func (v ConsumerView) msgIndexAtLine(line int) int {
	filtered := v.getFilteredMessages()
	current := 0
	for i, msg := range filtered {
		lines := v.countMessageLines(msg)
		if current+lines > line {
			return i
		}
		current += lines
	}
	if len(filtered) > 0 {
		return len(filtered) - 1
	}
	return 0
}

func (v ConsumerView) tick() tea.Cmd {
	return tea.Tick(50*time.Millisecond, func(t time.Time) tea.Msg {
		return TickMsg{}
	})
}

func (v ConsumerView) updateSetup(msg tea.KeyMsg) (ConsumerView, tea.Cmd) {
	var cmd tea.Cmd

	switch {
	case key.Matches(msg, v.keys.Tab):
		v.focusIndex = (v.focusIndex + 1) % 3
		v.updateSetupFocus()
		return v, nil
	case key.Matches(msg, v.keys.ShiftTab):
		v.focusIndex--
		if v.focusIndex < 0 {
			v.focusIndex = 2
		}
		v.updateSetupFocus()
		return v, nil
	case key.Matches(msg, v.keys.Enter):
		if v.focusIndex == 2 {
			return v.startConsuming()
		}
	case msg.String() == "left", msg.String() == "h":
		if v.focusIndex == 1 {
			if v.offsetOption == offsetLatest {
				v.offsetOption = offsetEarliest
			}
			return v, nil
		}
	case msg.String() == "right", msg.String() == "l":
		if v.focusIndex == 1 {
			if v.offsetOption == offsetEarliest {
				v.offsetOption = offsetLatest
			}
			return v, nil
		}
	}

	if v.focusIndex == 0 {
		v.groupIDInput, cmd = v.groupIDInput.Update(msg)
	}

	return v, cmd
}

func (v *ConsumerView) updateSetupFocus() {
	if v.focusIndex == 0 {
		v.groupIDInput.Focus()
	} else {
		v.groupIDInput.Blur()
	}
}

func (v ConsumerView) updateConsuming(msg tea.KeyMsg) (ConsumerView, tea.Cmd) {
	// Handle filter input mode
	if v.filtering {
		return v.updateFiltering(msg)
	}

	visibleLines := v.getVisibleLineCount()
	totalLines := v.getTotalContentLines()
	maxScroll := totalLines - visibleLines
	if maxScroll < 0 {
		maxScroll = 0
	}

	filtered := v.getFilteredMessages()

	switch {
	case msg.String() == "/":
		v.filtering = true
		v.filterInput.Focus()
		return v, nil
	case msg.String() == "p":
		v.paused = !v.paused
		return v, nil
	case msg.String() == "s":
		v.autoScroll = !v.autoScroll
		if v.autoScroll {
			v.scrollToBottom()
		}
		return v, nil
	case msg.String() == "c":
		v.messages = []kafka.ConsumedMessage{}
		v.scrollOffset = 0
		v.cursorIdx = 0
		return v, nil
	case msg.String() == "e":
		return v, v.exportMessages()
	case msg.String() == "y":
		return v.copyLastMessage()
	case key.Matches(msg, v.keys.Enter):
		if len(filtered) > 0 {
			v.detailScroll = 0
			v.state = stateDetail
		}
		return v, nil
	case msg.String() == "k", msg.String() == "up":
		v.autoScroll = false
		if v.cursorIdx > 0 {
			v.cursorIdx--
			v.ensureSelectedVisible()
		}
		return v, nil
	case msg.String() == "j", msg.String() == "down":
		v.autoScroll = false
		if v.cursorIdx < len(filtered)-1 {
			v.cursorIdx++
			v.ensureSelectedVisible()
		}
		return v, nil
	case msg.String() == "g":
		v.autoScroll = false
		v.cursorIdx = 0
		v.scrollOffset = 0
		return v, nil
	case msg.String() == "G":
		v.autoScroll = false
		if len(filtered) > 0 {
			v.cursorIdx = len(filtered) - 1
		}
		v.scrollToBottom()
		return v, nil
	case msg.String() == "pgup":
		v.autoScroll = false
		v.scrollOffset -= visibleLines
		if v.scrollOffset < 0 {
			v.scrollOffset = 0
		}
		v.cursorIdx = v.msgIndexAtLine(v.scrollOffset)
		return v, nil
	case msg.String() == "pgdown":
		v.autoScroll = false
		v.scrollOffset += visibleLines
		if v.scrollOffset > maxScroll {
			v.scrollOffset = maxScroll
		}
		v.cursorIdx = v.msgIndexAtLine(v.scrollOffset)
		return v, nil
	case key.Matches(msg, v.keys.Esc), msg.String() == "q":
		return v, v.stopConsuming()
	}

	return v, nil
}

func (v ConsumerView) updateFiltering(msg tea.KeyMsg) (ConsumerView, tea.Cmd) {
	var cmd tea.Cmd

	switch {
	case key.Matches(msg, v.keys.Esc):
		// Clear filter and exit filter mode
		v.filtering = false
		v.filterQuery = ""
		v.filterInput.SetValue("")
		v.filterInput.Blur()
		v.scrollOffset = 0
		v.cursorIdx = 0
		return v, nil
	case key.Matches(msg, v.keys.Enter):
		// Keep filter and exit filter mode
		v.filtering = false
		v.filterQuery = v.filterInput.Value()
		v.filterInput.Blur()
		v.scrollOffset = 0
		v.cursorIdx = 0
		return v, nil
	}

	v.filterInput, cmd = v.filterInput.Update(msg)
	// Live filter as user types
	v.filterQuery = v.filterInput.Value()
	v.scrollOffset = 0
	v.cursorIdx = 0
	return v, cmd
}

func (v ConsumerView) updateDetail(msg tea.KeyMsg) (ConsumerView, tea.Cmd) {
	filtered := v.getFilteredMessages()

	switch {
	case key.Matches(msg, v.keys.Esc), msg.String() == "q":
		// Return to consuming view; keep cursorIdx so list highlights same message
		v.state = stateConsuming
		v.detailScroll = 0
		v.ensureSelectedVisible()
		return v, nil
	case msg.String() == "j", msg.String() == "down":
		// Next message
		if v.cursorIdx < len(filtered)-1 {
			v.cursorIdx++
			v.detailScroll = 0
		}
		return v, nil
	case msg.String() == "k", msg.String() == "up":
		// Previous message
		if v.cursorIdx > 0 {
			v.cursorIdx--
			v.detailScroll = 0
		}
		return v, nil
	case msg.String() == "J": // Shift+J to scroll down within message
		v.detailScroll++
		return v, nil
	case msg.String() == "K": // Shift+K to scroll up within message
		if v.detailScroll > 0 {
			v.detailScroll--
		}
		return v, nil
	case msg.String() == "y":
		// Copy current message
		if v.cursorIdx < len(filtered) {
			msg := filtered[v.cursorIdx]
			var value string
			var prettyJSON bytes.Buffer
			if err := json.Indent(&prettyJSON, []byte(msg.Value), "", "  "); err == nil {
				value = prettyJSON.String()
			} else {
				value = msg.Value
			}
			if err := common.CopyToClipboard(value); err != nil {
				v.copyStatus = fmt.Sprintf("Copy failed: %v", err)
			} else {
				v.copyStatus = "Copied message value to clipboard"
			}
			return v, tea.Tick(3*time.Second, func(t time.Time) tea.Msg {
				return clearCopyStatusMsg{}
			})
		}
		return v, nil
	case msg.String() == "g":
		// First message
		v.cursorIdx = 0
		v.detailScroll = 0
		return v, nil
	case msg.String() == "G":
		// Last message
		if len(filtered) > 0 {
			v.cursorIdx = len(filtered) - 1
			v.detailScroll = 0
		}
		return v, nil
	}
	return v, nil
}

func (v ConsumerView) matchesFilter(msg kafka.ConsumedMessage) bool {
	if v.filterQuery == "" {
		return true
	}

	query := v.filterQuery
	queryLower := strings.ToLower(query)

	// Check for prefix filters
	if strings.HasPrefix(queryLower, "key:") {
		searchTerm := strings.TrimPrefix(query, query[:4])
		return strings.Contains(strings.ToLower(msg.Key), strings.ToLower(searchTerm))
	}
	if strings.HasPrefix(queryLower, "value:") {
		searchTerm := strings.TrimPrefix(query, query[:6])
		return strings.Contains(strings.ToLower(msg.Value), strings.ToLower(searchTerm))
	}
	if strings.HasPrefix(queryLower, "header:") {
		searchTerm := strings.ToLower(strings.TrimPrefix(query, query[:7]))
		for _, h := range msg.Headers {
			if strings.Contains(strings.ToLower(h.Key), searchTerm) ||
				strings.Contains(strings.ToLower(h.Value), searchTerm) {
				return true
			}
		}
		return false
	}

	// Search all fields
	if strings.Contains(strings.ToLower(msg.Key), queryLower) {
		return true
	}
	if strings.Contains(strings.ToLower(msg.Value), queryLower) {
		return true
	}
	for _, h := range msg.Headers {
		if strings.Contains(strings.ToLower(h.Key), queryLower) ||
			strings.Contains(strings.ToLower(h.Value), queryLower) {
			return true
		}
	}
	return false
}

func (v ConsumerView) getFilteredMessages() []kafka.ConsumedMessage {
	if v.filterQuery == "" {
		return v.messages
	}
	var filtered []kafka.ConsumedMessage
	for _, msg := range v.messages {
		if v.matchesFilter(msg) {
			filtered = append(filtered, msg)
		}
	}
	return filtered
}

func (v *ConsumerView) getOffsetReset() string {
	if v.offsetOption == offsetEarliest {
		return "earliest"
	}
	return "latest"
}

func (v ConsumerView) exportMessages() tea.Cmd {
	// Export filtered messages (or all if no filter)
	messages := v.getFilteredMessages()
	if len(messages) == 0 {
		return func() tea.Msg {
			return ExportCompleteMsg{Err: fmt.Errorf("no messages to export")}
		}
	}

	topic := v.topic

	return func() tea.Msg {
		filepath, err := config.ExportFilename(topic)
		if err != nil {
			return ExportCompleteMsg{Err: err}
		}

		for _, msg := range messages {
			// Convert value to raw JSON if possible, otherwise wrap as string
			var valueJSON json.RawMessage
			if json.Valid([]byte(msg.Value)) {
				valueJSON = json.RawMessage(msg.Value)
			} else {
				// Wrap non-JSON values as a JSON string
				escaped, _ := json.Marshal(msg.Value)
				valueJSON = escaped
			}

			// Convert headers
			var headers []config.ExportHeader
			for _, h := range msg.Headers {
				headers = append(headers, config.ExportHeader{
					Key:   h.Key,
					Value: h.Value,
				})
			}

			exportMsg := config.ExportedMessage{
				Key:       msg.Key,
				Value:     valueJSON,
				Partition: msg.Partition,
				Offset:    msg.Offset,
				Timestamp: msg.Timestamp.Format(time.RFC3339),
				Headers:   headers,
			}

			if err := config.WriteExportLine(filepath, exportMsg); err != nil {
				return ExportCompleteMsg{Err: err}
			}
		}

		return ExportCompleteMsg{
			FilePath: filepath,
			Count:    len(messages),
		}
	}
}

func (v ConsumerView) copyLastMessage() (ConsumerView, tea.Cmd) {
	filtered := v.getFilteredMessages()
	if len(filtered) == 0 {
		v.copyStatus = "No messages to copy"
		return v, tea.Tick(3*time.Second, func(t time.Time) tea.Msg {
			return clearCopyStatusMsg{}
		})
	}

	// Copy the last message value
	msg := filtered[len(filtered)-1]

	// Pretty print JSON if possible
	var value string
	var prettyJSON bytes.Buffer
	if err := json.Indent(&prettyJSON, []byte(msg.Value), "", "  "); err == nil {
		value = prettyJSON.String()
	} else {
		value = msg.Value
	}

	// Copy to clipboard using OSC 52
	if err := common.CopyToClipboard(value); err != nil {
		v.copyStatus = fmt.Sprintf("Copy failed: %v", err)
	} else {
		v.copyStatus = "Copied message value to clipboard"
	}

	return v, tea.Tick(3*time.Second, func(t time.Time) tea.Msg {
		return clearCopyStatusMsg{}
	})
}

func (v ConsumerView) startConsuming() (ConsumerView, tea.Cmd) {
	groupID := v.groupIDInput.Value()
	if groupID == "" {
		groupID = "lazy-kafka-consumer"
	}

	v.err = nil
	v.messages = []kafka.ConsumedMessage{}
	v.scrollOffset = 0
	v.ctx, v.cancel = context.WithCancel(context.Background())

	bootstrapServers := v.bootstrapServers
	topic := v.topic
	auth := v.authConfig
	offsetReset := v.getOffsetReset()
	ctx := v.ctx

	msgChan := make(chan kafka.ConsumedMessage, 100)
	errChan := make(chan error, 10)

	cmd := func() tea.Msg {
		consumer, err := kafka.NewConsumerWithAuth(bootstrapServers, groupID, offsetReset, auth)
		if err != nil {
			return err
		}

		err = consumer.Subscribe([]string{topic})
		if err != nil {
			consumer.Close()
			return err
		}

		consumer.Start(ctx, msgChan, errChan)

		return ConsumerStartedMsg{
			Consumer: consumer,
			MsgChan:  msgChan,
			ErrChan:  errChan,
		}
	}

	return v, cmd
}

func (v ConsumerView) stopConsuming() tea.Cmd {
	cancel := v.cancel
	consumer := v.consumer

	return func() tea.Msg {
		if cancel != nil {
			cancel()
		}
		if consumer != nil {
			// Safe to call multiple times due to mutex in Consumer.Close()
			consumer.Close()
		}
		return ConsumerStoppedMsg{}
	}
}

// Close cleans up resources (safe to call multiple times)
func (v *ConsumerView) Close() {
	// Blur text inputs to stop any pending blink commands
	v.groupIDInput.Blur()
	v.filterInput.Blur()

	if v.cancel != nil {
		v.cancel()
		v.cancel = nil
	}
	if v.consumer != nil {
		// Safe to call multiple times due to mutex in Consumer.Close()
		v.consumer.Close()
		v.consumer = nil
	}
	v.msgChan = nil
	v.errChan = nil
}

// View renders the consumer view
func (v ConsumerView) View() string {
	if v.state == stateSetup {
		return v.renderSetup()
	}
	if v.state == stateDetail {
		return v.renderDetail()
	}
	return v.renderConsuming()
}

func (v ConsumerView) renderSetup() string {
	var s strings.Builder

	title := v.styles.Title.Render("Consumer")
	s.WriteString(title + "\n")
	s.WriteString(v.styles.Subtitle.Render("Topic: "+v.topic) + "\n\n")

	// Consumer Group
	groupLabel := "Consumer Group:"
	if v.focusIndex == 0 {
		groupLabel = v.styles.MessageKey.Render(groupLabel)
	}
	s.WriteString(groupLabel + "\n")
	s.WriteString(v.groupIDInput.View() + "\n\n")

	// Offset selector
	offsetLabel := "Start From:"
	if v.focusIndex == 1 {
		offsetLabel = v.styles.MessageKey.Render(offsetLabel)
	}
	s.WriteString(offsetLabel + "\n")

	earliestStyle := v.styles.Button
	latestStyle := v.styles.Button
	if v.offsetOption == offsetEarliest {
		earliestStyle = v.styles.ButtonFocused
	} else {
		latestStyle = v.styles.ButtonFocused
	}

	offsetSelector := lipgloss.JoinHorizontal(lipgloss.Center,
		earliestStyle.Render("◀ Earliest"),
		"  ",
		latestStyle.Render("Latest ▶"),
	)
	s.WriteString(offsetSelector + "\n")
	s.WriteString(v.styles.MessageMeta.Render("  earliest = all messages | latest = new messages only") + "\n\n")

	// Start button
	startStyle := v.styles.Button
	if v.focusIndex == 2 {
		startStyle = v.styles.ButtonFocused
	}
	s.WriteString(startStyle.Render("Start Consuming") + "\n")

	if v.err != nil {
		s.WriteString("\n" + v.styles.StatusError.Render(fmt.Sprintf("Error: %v", v.err)))
	}

	s.WriteString("\n" + v.styles.Help.Render("tab: next | ←/→: change offset | enter: start | esc: back"))

	return lipgloss.NewStyle().Padding(1, 2).Render(s.String())
}

func (v ConsumerView) getVisibleLineCount() int {
	// Header takes 2 lines (header + separator), footer takes 1 line
	// Filter input adds 1 line when active or when filter is set
	filterLines := 0
	if v.filtering || v.filterQuery != "" {
		filterLines = 1
	}
	return v.height - 3 - filterLines
}

func (v ConsumerView) getTotalContentLines() int {
	filtered := v.getFilteredMessages()
	if len(filtered) == 0 {
		return 1 // "Waiting for messages..." or "No matches"
	}

	total := 0
	for _, msg := range filtered {
		total += v.countMessageLines(msg)
	}
	return total
}

func (v ConsumerView) countMessageLines(msg kafka.ConsumedMessage) int {
	lines := 2 // separator + key/meta line

	if len(msg.Headers) > 0 {
		lines++ // "Headers:" line
		lines += len(msg.Headers)
	}

	// Count value lines (no label prefix in formatMessage, just the content)
	value := msg.Value
	var prettyJSON bytes.Buffer
	if err := json.Indent(&prettyJSON, []byte(value), "", "  "); err == nil {
		value = prettyJSON.String()
	}
	lines += strings.Count(value, "\n") + 1

	return lines
}

func (v ConsumerView) renderConsuming() string {
	// Use full terminal dimensions
	width := v.width
	if width < 40 {
		width = 80
	}
	height := v.height
	if height < 10 {
		height = 24
	}

	// We'll build exactly `height` lines
	output := make([]string, height)

	// Header (line 0)
	scrollStatus := "AUTO"
	if !v.autoScroll {
		scrollStatus = "MANUAL"
	}
	offsetStr := "latest"
	if v.offsetOption == offsetEarliest {
		offsetStr = "earliest"
	}
	pausedStr := ""
	if v.paused {
		pausedStr = " | PAUSED"
	}
	// Show filter stats
	filterStr := ""
	filteredMsgs := v.getFilteredMessages()
	if v.filterQuery != "" {
		filterStr = fmt.Sprintf(" | filter: %d/%d", len(filteredMsgs), len(v.messages))
	}
	headerText := fmt.Sprintf(" CONSUMER | %s | %s | scroll:%s | msgs:%d%s%s",
		v.topic, offsetStr, scrollStatus, len(v.messages), pausedStr, filterStr)
	headerStyle := lipgloss.NewStyle().Bold(true).Foreground(lipgloss.Color("86"))
	if v.paused {
		headerStyle = headerStyle.Foreground(lipgloss.Color("214")) // Orange for paused
	}
	output[0] = headerStyle.Render(headerText)

	// Separator (line 1) or filter input
	lineIdx := 1
	if v.filtering {
		filterLabel := lipgloss.NewStyle().Foreground(lipgloss.Color("214")).Render("/")
		output[lineIdx] = filterLabel + v.filterInput.View()
		lineIdx++
	} else if v.filterQuery != "" {
		filterInfo := lipgloss.NewStyle().Foreground(lipgloss.Color("214")).Render(
			fmt.Sprintf(" Filter: %q (press / to edit, esc to clear)", v.filterQuery))
		output[lineIdx] = filterInfo
		lineIdx++
	}
	output[lineIdx] = lipgloss.NewStyle().Foreground(lipgloss.Color("241")).Render(strings.Repeat("─", width))

	// Footer (last line) - show status or help
	footerText := " enter:detail | /:filter | e:export | y:copy | p:pause | c:clear | j/k:scroll | q:stop"
	if v.exportStatus != "" {
		footerText = " " + v.exportStatus
	} else if v.copyStatus != "" {
		footerText = " " + v.copyStatus
	}
	output[height-1] = lipgloss.NewStyle().Foreground(lipgloss.Color("241")).Render(footerText)

	// Content area: lines after header/filter/separator to height-2
	contentStartLine := lineIdx + 1
	contentHeight := height - contentStartLine - 1
	if contentHeight < 1 {
		contentHeight = 1
	}

	// Compute which message to highlight (follow tail when auto-scrolling)
	effectiveSelectedIdx := v.cursorIdx
	if v.autoScroll && len(filteredMsgs) > 0 {
		effectiveSelectedIdx = len(filteredMsgs) - 1
	}

	// Get all message lines
	allContent := v.renderMessages(effectiveSelectedIdx)
	contentLines := strings.Split(allContent, "\n")

	// Remove trailing empty lines
	for len(contentLines) > 0 && contentLines[len(contentLines)-1] == "" {
		contentLines = contentLines[:len(contentLines)-1]
	}
	if len(contentLines) == 0 {
		if v.filterQuery != "" && len(v.messages) > 0 {
			contentLines = []string{"No messages match filter..."}
		} else {
			contentLines = []string{"Waiting for messages..."}
		}
	}

	// Calculate scroll position
	totalLines := len(contentLines)
	scrollPos := v.scrollOffset
	if v.autoScroll {
		scrollPos = totalLines - contentHeight
	}
	if scrollPos < 0 {
		scrollPos = 0
	}
	if totalLines > contentHeight && scrollPos > totalLines-contentHeight {
		scrollPos = totalLines - contentHeight
	}

	// Fill content lines
	for i := 0; i < contentHeight; i++ {
		srcIdx := scrollPos + i
		if srcIdx >= 0 && srcIdx < len(contentLines) {
			output[contentStartLine+i] = contentLines[srcIdx]
		} else {
			output[contentStartLine+i] = ""
		}
	}

	// Join with newlines - this gives us exactly `height` lines
	return strings.Join(output, "\n")
}

func (v ConsumerView) renderMessages(selectedIdx int) string {
	filtered := v.getFilteredMessages()
	if len(filtered) == 0 {
		if v.filterQuery != "" && len(v.messages) > 0 {
			return v.styles.MessageMeta.Render("No messages match filter...")
		}
		return v.styles.MessageMeta.Render("Waiting for messages...")
	}

	var s strings.Builder
	for i, msg := range filtered {
		s.WriteString(v.formatMessage(msg, i == selectedIdx))
	}
	return s.String()
}

func (v ConsumerView) formatMessage(msg kafka.ConsumedMessage, selected bool) string {
	var s strings.Builder

	// Separator line - bright with arrow when selected
	if selected {
		sep := lipgloss.NewStyle().Foreground(lipgloss.Color("86")).Bold(true).Render("▶ " + strings.Repeat("─", 58))
		s.WriteString(sep + "\n")
	} else {
		s.WriteString(lipgloss.NewStyle().Foreground(lipgloss.Color("241")).Render(strings.Repeat("─", 60)) + "\n")
	}

	// Key and metadata on one line
	keyStr := "(null)"
	if msg.Key != "" {
		keyStr = msg.Key
	}
	meta := fmt.Sprintf("Key: %s | P:%d O:%d | %s",
		keyStr,
		msg.Partition,
		msg.Offset,
		msg.Timestamp.Format("15:04:05"),
	)
	if selected {
		s.WriteString(lipgloss.NewStyle().Foreground(lipgloss.Color("86")).Bold(true).Render(meta) + "\n")
	} else {
		s.WriteString(v.styles.MessageMeta.Render(meta) + "\n")
	}

	// Headers if present
	if len(msg.Headers) > 0 {
		s.WriteString("Headers:\n")
		for _, h := range msg.Headers {
			s.WriteString(fmt.Sprintf("  %s: %s\n", h.Key, h.Value))
		}
	}

	// Value - with syntax highlighting for JSON
	s.WriteString(common.FormatJSONValue(msg.Value) + "\n")

	return s.String()
}

func (v ConsumerView) renderDetail() string {
	filtered := v.getFilteredMessages()
	if len(filtered) == 0 || v.cursorIdx >= len(filtered) {
		return "No message selected"
	}

	msg := filtered[v.cursorIdx]
	width := v.width
	if width < 40 {
		width = 80
	}
	height := v.height
	if height < 10 {
		height = 24
	}

	output := make([]string, height)

	// Header
	headerText := fmt.Sprintf(" MESSAGE DETAIL | %d/%d | P:%d O:%d",
		v.cursorIdx+1, len(filtered), msg.Partition, msg.Offset)
	headerStyle := lipgloss.NewStyle().Bold(true).Foreground(lipgloss.Color("86"))
	output[0] = headerStyle.Render(headerText)

	// Separator
	output[1] = lipgloss.NewStyle().Foreground(lipgloss.Color("241")).Render(strings.Repeat("─", width))

	// Footer
	footerText := " j/k:prev/next msg | J/K:scroll | y:copy | g/G:first/last | esc:back"
	if v.copyStatus != "" {
		footerText = " " + v.copyStatus
	}
	output[height-1] = lipgloss.NewStyle().Foreground(lipgloss.Color("241")).Render(footerText)

	// Content area
	contentHeight := height - 3
	var content strings.Builder

	// Key section
	keyStyle := lipgloss.NewStyle().Bold(true).Foreground(lipgloss.Color("214"))
	labelStyle := lipgloss.NewStyle().Bold(true).Foreground(lipgloss.Color("252"))

	content.WriteString(labelStyle.Render("Key: "))
	if msg.Key != "" {
		content.WriteString(keyStyle.Render(msg.Key))
	} else {
		content.WriteString(lipgloss.NewStyle().Foreground(lipgloss.Color("241")).Render("(null)"))
	}
	content.WriteString("\n\n")

	// Metadata section
	content.WriteString(labelStyle.Render("Partition: "))
	content.WriteString(fmt.Sprintf("%d", msg.Partition))
	content.WriteString("  ")
	content.WriteString(labelStyle.Render("Offset: "))
	content.WriteString(fmt.Sprintf("%d", msg.Offset))
	content.WriteString("\n")
	content.WriteString(labelStyle.Render("Timestamp: "))
	content.WriteString(msg.Timestamp.Format("2006-01-02 15:04:05.000 MST"))
	content.WriteString("\n\n")

	// Headers section
	if len(msg.Headers) > 0 {
		content.WriteString(labelStyle.Render("Headers:"))
		content.WriteString("\n")
		for _, h := range msg.Headers {
			content.WriteString(fmt.Sprintf("  %s: %s\n",
				lipgloss.NewStyle().Foreground(lipgloss.Color("81")).Render(h.Key),
				lipgloss.NewStyle().Foreground(lipgloss.Color("114")).Render(h.Value)))
		}
		content.WriteString("\n")
	}

	// Value section with syntax highlighting
	content.WriteString(labelStyle.Render("Value:"))
	content.WriteString("\n")
	content.WriteString(common.SyntaxHighlightJSON(msg.Value))

	// Split content into lines and apply scroll
	contentLines := strings.Split(content.String(), "\n")
	scrollPos := v.detailScroll
	maxScroll := len(contentLines) - contentHeight
	if maxScroll < 0 {
		maxScroll = 0
	}
	if scrollPos > maxScroll {
		scrollPos = maxScroll
	}

	for i := 0; i < contentHeight; i++ {
		srcIdx := scrollPos + i
		if srcIdx >= 0 && srcIdx < len(contentLines) {
			output[2+i] = contentLines[srcIdx]
		} else {
			output[2+i] = ""
		}
	}

	return strings.Join(output, "\n")
}
