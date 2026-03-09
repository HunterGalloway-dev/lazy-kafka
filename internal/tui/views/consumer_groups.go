package views

import (
	"fmt"
	"sort"
	"strconv"
	"strings"

	"github.com/charmbracelet/bubbles/key"
	"github.com/charmbracelet/bubbles/textinput"
	tea "github.com/charmbracelet/bubbletea"
	"github.com/charmbracelet/lipgloss"
	"github.com/HunterGalloway-dev/lazy-kafka/internal/kafka"
	"github.com/HunterGalloway-dev/lazy-kafka/internal/tui/common"
)

// ConsumerGroupsLoadedMsg is sent when groups are loaded
type ConsumerGroupsLoadedMsg struct {
	Groups []kafka.ConsumerGroupInfo
	Err    error
}

// ConsumerGroupDetailMsg is sent when group details are loaded
type ConsumerGroupDetailMsg struct {
	Details []kafka.ConsumerGroupDetail
	Err     error
}

// OffsetResetMsg is sent when offset reset completes
type OffsetResetMsg struct {
	Err error
}

type groupsViewState int

const (
	groupsStateList groupsViewState = iota
	groupsStateDetail
	groupsStateReset
)

// ConsumerGroupsView displays consumer group information
type ConsumerGroupsView struct {
	styles      common.Styles
	keys        common.KeyMap
	client      *kafka.Client
	state       groupsViewState
	groups      []kafka.ConsumerGroupInfo
	details     []kafka.ConsumerGroupDetail
	cursor      int
	detailIdx   int
	err         error
	loading     bool
	width       int
	height      int
	scrollOffset int

	// Reset offset state
	resetFocus   int // 0=type selector, 1=offset input, 2=confirm button
	resetType    string // "earliest", "latest", "specific"
	offsetInput  textinput.Model
	resetTopic   string
	resetStatus  string
}

// NewConsumerGroupsView creates a new consumer groups view
func NewConsumerGroupsView(styles common.Styles, keys common.KeyMap, client *kafka.Client) ConsumerGroupsView {
	offsetInput := textinput.New()
	offsetInput.Placeholder = "Enter offset number"
	offsetInput.CharLimit = 20
	offsetInput.Width = 20

	return ConsumerGroupsView{
		styles:     styles,
		keys:       keys,
		client:     client,
		state:      groupsStateList,
		groups:     []kafka.ConsumerGroupInfo{},
		loading:    true,
		width:      80,
		height:     24,
		resetType:  "earliest",
		offsetInput: offsetInput,
	}
}

// Init initializes the view
func (v ConsumerGroupsView) Init() tea.Cmd {
	return v.loadGroups()
}

func (v ConsumerGroupsView) loadGroups() tea.Cmd {
	client := v.client
	return func() tea.Msg {
		groups, err := client.ListConsumerGroups()
		return ConsumerGroupsLoadedMsg{Groups: groups, Err: err}
	}
}

func (v ConsumerGroupsView) loadGroupDetail(groupID string) tea.Cmd {
	client := v.client
	return func() tea.Msg {
		details, err := client.DescribeConsumerGroup(groupID)
		return ConsumerGroupDetailMsg{Details: details, Err: err}
	}
}

// Update handles messages
func (v ConsumerGroupsView) Update(msg tea.Msg) (ConsumerGroupsView, tea.Cmd) {
	switch msg := msg.(type) {
	case tea.WindowSizeMsg:
		if msg.Width > 0 {
			v.width = msg.Width
		}
		if msg.Height > 0 {
			v.height = msg.Height
		}
		return v, nil

	case ConsumerGroupsLoadedMsg:
		v.loading = false
		if msg.Err != nil {
			v.err = msg.Err
		} else {
			v.groups = msg.Groups
			// Sort groups alphabetically
			sort.Slice(v.groups, func(i, j int) bool {
				return v.groups[i].GroupID < v.groups[j].GroupID
			})
		}
		return v, nil

	case ConsumerGroupDetailMsg:
		v.loading = false
		if msg.Err != nil {
			v.err = msg.Err
		} else {
			v.details = msg.Details
			v.state = groupsStateDetail
		}
		return v, nil

	case OffsetResetMsg:
		v.loading = false
		if msg.Err != nil {
			v.resetStatus = fmt.Sprintf("Error: %v", msg.Err)
		} else {
			v.resetStatus = "Offsets reset successfully!"
			v.state = groupsStateDetail
			// Reload details
			if len(v.groups) > v.cursor {
				return v, v.loadGroupDetail(v.groups[v.cursor].GroupID)
			}
		}
		return v, nil

	case tea.KeyMsg:
		switch v.state {
		case groupsStateList:
			return v.updateList(msg)
		case groupsStateDetail:
			return v.updateDetail(msg)
		case groupsStateReset:
			return v.updateReset(msg)
		}
	}

	return v, nil
}

func (v ConsumerGroupsView) updateList(msg tea.KeyMsg) (ConsumerGroupsView, tea.Cmd) {
	switch {
	case key.Matches(msg, v.keys.Up):
		if v.cursor > 0 {
			v.cursor--
		}
	case key.Matches(msg, v.keys.Down):
		if v.cursor < len(v.groups)-1 {
			v.cursor++
		}
	case key.Matches(msg, v.keys.Enter):
		if len(v.groups) > v.cursor {
			v.loading = true
			return v, v.loadGroupDetail(v.groups[v.cursor].GroupID)
		}
	case msg.String() == "r":
		v.loading = true
		return v, v.loadGroups()
	}
	return v, nil
}

func (v ConsumerGroupsView) updateDetail(msg tea.KeyMsg) (ConsumerGroupsView, tea.Cmd) {
	maxScroll := len(v.details) - 1
	if maxScroll < 0 {
		maxScroll = 0
	}

	switch {
	case key.Matches(msg, v.keys.Esc):
		v.state = groupsStateList
		v.details = nil
		v.scrollOffset = 0
		v.resetStatus = ""
		return v, nil
	case key.Matches(msg, v.keys.Up), msg.String() == "k":
		if v.detailIdx > 0 {
			v.detailIdx--
		}
	case key.Matches(msg, v.keys.Down), msg.String() == "j":
		if v.detailIdx < len(v.details)-1 {
			v.detailIdx++
		}
	case msg.String() == "o":
		// Reset offsets
		if len(v.details) > v.detailIdx {
			v.resetTopic = v.details[v.detailIdx].Topic
			v.state = groupsStateReset
			v.resetFocus = 0
			v.resetStatus = ""
		}
	case msg.String() == "r":
		if len(v.groups) > v.cursor {
			v.loading = true
			return v, v.loadGroupDetail(v.groups[v.cursor].GroupID)
		}
	}
	return v, nil
}

func (v ConsumerGroupsView) updateReset(msg tea.KeyMsg) (ConsumerGroupsView, tea.Cmd) {
	var cmd tea.Cmd

	switch {
	case key.Matches(msg, v.keys.Esc):
		v.state = groupsStateDetail
		v.resetStatus = ""
		v.offsetInput.SetValue("")
		return v, nil
	case key.Matches(msg, v.keys.Tab):
		v.resetFocus = (v.resetFocus + 1) % 3
		v.updateResetFocus()
		return v, nil
	case key.Matches(msg, v.keys.ShiftTab):
		v.resetFocus--
		if v.resetFocus < 0 {
			v.resetFocus = 2
		}
		v.updateResetFocus()
		return v, nil
	case key.Matches(msg, v.keys.Enter):
		if v.resetFocus == 2 {
			return v.executeReset()
		}
	case msg.String() == "left", msg.String() == "h":
		if v.resetFocus == 0 {
			switch v.resetType {
			case "latest":
				v.resetType = "specific"
			case "specific":
				v.resetType = "earliest"
			case "earliest":
				v.resetType = "latest"
			}
		}
		return v, nil
	case msg.String() == "right", msg.String() == "l":
		if v.resetFocus == 0 {
			switch v.resetType {
			case "earliest":
				v.resetType = "specific"
			case "specific":
				v.resetType = "latest"
			case "latest":
				v.resetType = "earliest"
			}
		}
		return v, nil
	}

	if v.resetFocus == 1 {
		v.offsetInput, cmd = v.offsetInput.Update(msg)
	}

	return v, cmd
}

func (v *ConsumerGroupsView) updateResetFocus() {
	if v.resetFocus == 1 {
		v.offsetInput.Focus()
	} else {
		v.offsetInput.Blur()
	}
}

func (v ConsumerGroupsView) executeReset() (ConsumerGroupsView, tea.Cmd) {
	var specificOffset int64
	if v.resetType == "specific" {
		val, err := strconv.ParseInt(v.offsetInput.Value(), 10, 64)
		if err != nil {
			v.resetStatus = "Invalid offset number"
			return v, nil
		}
		specificOffset = val
	}

	v.loading = true
	client := v.client
	groupID := v.groups[v.cursor].GroupID
	topic := v.resetTopic
	resetType := v.resetType

	return v, func() tea.Msg {
		err := client.ResetConsumerGroupOffsets(groupID, topic, resetType, specificOffset)
		return OffsetResetMsg{Err: err}
	}
}

// View renders the view
func (v ConsumerGroupsView) View() string {
	switch v.state {
	case groupsStateList:
		return v.renderList()
	case groupsStateDetail:
		return v.renderDetail()
	case groupsStateReset:
		return v.renderReset()
	}
	return ""
}

func (v ConsumerGroupsView) renderList() string {
	var s strings.Builder

	title := v.styles.Title.Render("Consumer Groups")
	s.WriteString(title + "\n\n")

	if v.loading {
		s.WriteString("Loading consumer groups...\n")
	} else if v.err != nil {
		s.WriteString(v.styles.StatusError.Render(fmt.Sprintf("Error: %v", v.err)) + "\n")
	} else if len(v.groups) == 0 {
		s.WriteString(v.styles.MessageMeta.Render("No consumer groups found") + "\n")
	} else {
		// Calculate visible area
		visibleHeight := v.height - 8
		if visibleHeight < 5 {
			visibleHeight = 5
		}

		startIdx := 0
		if v.cursor >= visibleHeight {
			startIdx = v.cursor - visibleHeight + 1
		}
		endIdx := startIdx + visibleHeight
		if endIdx > len(v.groups) {
			endIdx = len(v.groups)
		}

		for i := startIdx; i < endIdx; i++ {
			group := v.groups[i]
			cursor := "  "
			style := v.styles.MenuItem
			if i == v.cursor {
				cursor = "▸ "
				style = v.styles.MenuItemActive
			}

			stateColor := lipgloss.Color("241")
			switch group.State {
			case "Stable":
				stateColor = lipgloss.Color("82")
			case "Empty":
				stateColor = lipgloss.Color("214")
			case "Dead":
				stateColor = lipgloss.Color("196")
			}

			stateStr := lipgloss.NewStyle().Foreground(stateColor).Render(fmt.Sprintf("[%s]", group.State))
			line := fmt.Sprintf("%s%s %s", cursor, style.Render(group.GroupID), stateStr)
			s.WriteString(line + "\n")
		}

		s.WriteString(fmt.Sprintf("\nShowing %d-%d of %d groups\n", startIdx+1, endIdx, len(v.groups)))
	}

	help := v.styles.Help.Render("↑/k: up • ↓/j: down • enter: view details • r: refresh • esc: back")
	s.WriteString("\n" + help)

	return lipgloss.NewStyle().Padding(1, 2).Render(s.String())
}

func (v ConsumerGroupsView) renderDetail() string {
	var s strings.Builder

	if len(v.groups) <= v.cursor {
		return "No group selected"
	}

	groupID := v.groups[v.cursor].GroupID
	title := v.styles.Title.Render("Consumer Group: " + groupID)
	s.WriteString(title + "\n\n")

	if v.loading {
		s.WriteString("Loading group details...\n")
	} else if v.err != nil {
		s.WriteString(v.styles.StatusError.Render(fmt.Sprintf("Error: %v", v.err)) + "\n")
	} else if len(v.details) == 0 {
		s.WriteString(v.styles.MessageMeta.Render("No committed offsets found for this group") + "\n")
	} else {
		for i, detail := range v.details {
			cursor := "  "
			if i == v.detailIdx {
				cursor = "▸ "
			}

			topicHeader := fmt.Sprintf("%sTopic: %s (Total Lag: %d)", cursor, detail.Topic, detail.TotalLag)
			if i == v.detailIdx {
				topicHeader = v.styles.MenuItemActive.Render(topicHeader)
			}
			s.WriteString(topicHeader + "\n")

			// Sort partitions
			sort.Slice(detail.Partitions, func(a, b int) bool {
				return detail.Partitions[a].Partition < detail.Partitions[b].Partition
			})

			s.WriteString("    Partition  Current    End        Lag\n")
			for _, p := range detail.Partitions {
				lagColor := "82" // green
				if p.Lag > 1000 {
					lagColor = "196" // red
				} else if p.Lag > 100 {
					lagColor = "214" // orange
				}
				lagStr := lipgloss.NewStyle().Foreground(lipgloss.Color(lagColor)).Render(fmt.Sprintf("%d", p.Lag))

				currentStr := fmt.Sprintf("%d", p.CurrentOffset)
				if p.CurrentOffset < 0 {
					currentStr = "N/A"
				}

				line := fmt.Sprintf("    %-10d %-10s %-10d %s",
					p.Partition, currentStr, p.EndOffset, lagStr)
				s.WriteString(line + "\n")
			}
			s.WriteString("\n")
		}
	}

	if v.resetStatus != "" {
		s.WriteString(v.styles.StatusOK.Render(v.resetStatus) + "\n")
	}

	help := v.styles.Help.Render("↑/k: up • ↓/j: down • o: reset offsets • r: refresh • esc: back")
	s.WriteString("\n" + help)

	return lipgloss.NewStyle().Padding(1, 2).Render(s.String())
}

func (v ConsumerGroupsView) renderReset() string {
	var s strings.Builder

	title := v.styles.Title.Render("Reset Consumer Group Offsets")
	s.WriteString(title + "\n\n")

	s.WriteString(fmt.Sprintf("Group: %s\n", v.groups[v.cursor].GroupID))
	s.WriteString(fmt.Sprintf("Topic: %s\n\n", v.resetTopic))

	// Offset type selector
	typeLabel := "Reset to:"
	if v.resetFocus == 0 {
		typeLabel = v.styles.MessageKey.Render(typeLabel)
	}
	s.WriteString(typeLabel + "\n")

	earliestStyle := v.styles.Button
	latestStyle := v.styles.Button
	specificStyle := v.styles.Button
	switch v.resetType {
	case "earliest":
		earliestStyle = v.styles.ButtonFocused
	case "latest":
		latestStyle = v.styles.ButtonFocused
	case "specific":
		specificStyle = v.styles.ButtonFocused
	}

	typeSelector := lipgloss.JoinHorizontal(lipgloss.Center,
		earliestStyle.Render("◀ Earliest"),
		"  ",
		specificStyle.Render("Specific"),
		"  ",
		latestStyle.Render("Latest ▶"),
	)
	s.WriteString(typeSelector + "\n\n")

	// Specific offset input (only show if specific is selected)
	if v.resetType == "specific" {
		offsetLabel := "Offset:"
		if v.resetFocus == 1 {
			offsetLabel = v.styles.MessageKey.Render(offsetLabel)
		}
		s.WriteString(offsetLabel + "\n")
		s.WriteString(v.offsetInput.View() + "\n\n")
	}

	// Confirm button
	confirmStyle := v.styles.Button
	if v.resetFocus == 2 {
		confirmStyle = v.styles.ButtonFocused
	}
	s.WriteString(confirmStyle.Render("Reset Offsets") + "\n")

	if v.resetStatus != "" {
		s.WriteString("\n" + v.styles.StatusError.Render(v.resetStatus))
	}

	help := v.styles.Help.Render("tab: next • ←/→: change type • enter: confirm • esc: cancel")
	s.WriteString("\n\n" + help)

	return lipgloss.NewStyle().Padding(1, 2).Render(s.String())
}
