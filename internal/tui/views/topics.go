package views

import (
	"fmt"
	"sort"
	"strings"

	"github.com/charmbracelet/bubbles/key"
	"github.com/charmbracelet/bubbles/textinput"
	tea "github.com/charmbracelet/bubbletea"
	"github.com/charmbracelet/lipgloss"
	"github.com/HunterGalloway-dev/lazy-kafka/internal/config"
	"github.com/HunterGalloway-dev/lazy-kafka/internal/kafka"
	"github.com/HunterGalloway-dev/lazy-kafka/internal/tui/common"
)

// TopicSelectedMsg is sent when a topic is selected
type TopicSelectedMsg struct {
	Topic string
}

// TopicsLoadedMsg is sent when topics are loaded
type TopicsLoadedMsg struct {
	Topics []string
}

// TopicsView displays available topics
type TopicsView struct {
	styles         common.Styles
	keys           common.KeyMap
	topics         []string
	filteredTopics []string
	favorites      map[string]bool
	brokerName     string
	cursor         int
	loading        bool
	err            error
	selectable     bool
	client         *kafka.Client
	filterInput    textinput.Model
	filtering      bool
	filterQuery    string
}

// NewTopicsView creates a new topics view
func NewTopicsView(styles common.Styles, keys common.KeyMap, client *kafka.Client, selectable bool, brokerName string) TopicsView {
	filterInput := textinput.New()
	filterInput.Placeholder = "filter topics..."
	filterInput.CharLimit = 128
	filterInput.Width = 40

	// Load favorites from config
	favorites := make(map[string]bool)
	if cfg, err := config.Load(); err == nil {
		broker := cfg.GetBroker(brokerName)
		if broker != nil {
			for _, t := range broker.FavoriteTopics {
				favorites[t] = true
			}
		}
	}

	return TopicsView{
		styles:      styles,
		keys:        keys,
		client:      client,
		loading:     true,
		selectable:  selectable,
		filterInput: filterInput,
		brokerName:  brokerName,
		favorites:   favorites,
	}
}

// Init initializes the view
func (v TopicsView) Init() tea.Cmd {
	return v.loadTopics()
}

func (v TopicsView) loadTopics() tea.Cmd {
	return func() tea.Msg {
		topics, err := v.client.ListTopics()
		if err != nil {
			return err
		}
		sort.Strings(topics)
		return TopicsLoadedMsg{Topics: topics}
	}
}

// Update handles messages
func (v TopicsView) Update(msg tea.Msg) (TopicsView, tea.Cmd) {
	switch msg := msg.(type) {
	case TopicsLoadedMsg:
		v.loading = false
		v.topics = msg.Topics
		v.sortTopics()
		v.applyFilter()
	case error:
		v.loading = false
		v.err = msg
	case tea.KeyMsg:
		// Handle filter mode
		if v.filtering {
			switch {
			case key.Matches(msg, v.keys.Esc):
				v.filtering = false
				v.filterQuery = ""
				v.filterInput.SetValue("")
				v.filterInput.Blur()
				v.applyFilter()
				v.cursor = 0
				return v, nil
			case key.Matches(msg, v.keys.Enter):
				v.filtering = false
				v.filterInput.Blur()
				return v, nil
			default:
				var cmd tea.Cmd
				v.filterInput, cmd = v.filterInput.Update(msg)
				v.filterQuery = v.filterInput.Value()
				v.applyFilter()
				// Reset cursor if it's out of bounds
				if v.cursor >= len(v.filteredTopics) {
					v.cursor = 0
				}
				return v, cmd
			}
		}

		switch {
		case msg.String() == "/":
			v.filtering = true
			v.filterInput.Focus()
			return v, nil
		case msg.String() == "f":
			// Toggle favorite for current topic
			topics := v.getDisplayTopics()
			if len(topics) > 0 && v.cursor < len(topics) {
				topic := topics[v.cursor]
				if v.favorites[topic] {
					delete(v.favorites, topic)
				} else {
					v.favorites[topic] = true
				}
				// Save to config
				v.saveFavorites()
				// Re-sort topics
				v.sortTopics()
				v.applyFilter()
			}
			return v, nil
		case key.Matches(msg, v.keys.Up):
			if v.cursor > 0 {
				v.cursor--
			}
		case key.Matches(msg, v.keys.Down):
			topics := v.getDisplayTopics()
			if v.cursor < len(topics)-1 {
				v.cursor++
			}
		case key.Matches(msg, v.keys.Enter):
			topics := v.getDisplayTopics()
			if v.selectable && len(topics) > 0 && v.cursor < len(topics) {
				return v, func() tea.Msg {
					return TopicSelectedMsg{Topic: topics[v.cursor]}
				}
			}
		}
	}
	return v, nil
}

func (v *TopicsView) sortTopics() {
	// Sort favorites first, then alphabetically
	sort.Slice(v.topics, func(i, j int) bool {
		iFav := v.favorites[v.topics[i]]
		jFav := v.favorites[v.topics[j]]
		if iFav && !jFav {
			return true
		}
		if !iFav && jFav {
			return false
		}
		return v.topics[i] < v.topics[j]
	})
}

func (v *TopicsView) saveFavorites() {
	cfg, err := config.Load()
	if err != nil {
		return
	}
	broker := cfg.GetBroker(v.brokerName)
	if broker == nil {
		return
	}
	// Update favorites list
	broker.FavoriteTopics = nil
	for topic := range v.favorites {
		broker.FavoriteTopics = append(broker.FavoriteTopics, topic)
	}
	sort.Strings(broker.FavoriteTopics)
	cfg.Save()
}

func (v *TopicsView) applyFilter() {
	if v.filterQuery == "" {
		v.filteredTopics = v.topics
		return
	}

	query := strings.ToLower(v.filterQuery)
	v.filteredTopics = nil
	for _, topic := range v.topics {
		if strings.Contains(strings.ToLower(topic), query) {
			v.filteredTopics = append(v.filteredTopics, topic)
		}
	}
}

func (v TopicsView) getDisplayTopics() []string {
	if v.filterQuery != "" {
		return v.filteredTopics
	}
	return v.topics
}

// View renders the topics list
func (v TopicsView) View() string {
	var s string

	title := v.styles.Title.Render("Available Topics")
	s += title + "\n"

	// Show filter input
	if v.filtering {
		s += "Filter: " + v.filterInput.View() + "\n\n"
	} else if v.filterQuery != "" {
		s += v.styles.Subtitle.Render(fmt.Sprintf("Filter: %s (showing %d/%d)", v.filterQuery, len(v.filteredTopics), len(v.topics))) + "\n\n"
	} else {
		s += "\n"
	}

	if v.loading {
		s += v.styles.Subtitle.Render("Loading topics...")
	} else if v.err != nil {
		s += v.styles.StatusError.Render(fmt.Sprintf("Error: %v", v.err))
	} else {
		topics := v.getDisplayTopics()
		if len(topics) == 0 {
			if v.filterQuery != "" {
				s += v.styles.Subtitle.Render("No topics match filter")
			} else {
				s += v.styles.Subtitle.Render("No topics found")
			}
		} else {
			// Display topics with scrolling if needed
			maxVisible := 15
			start := 0
			if v.cursor >= maxVisible {
				start = v.cursor - maxVisible + 1
			}
			end := start + maxVisible
			if end > len(topics) {
				end = len(topics)
			}

			for i := start; i < end; i++ {
				topic := topics[i]
				cursor := "  "
				style := v.styles.ListItem
				if i == v.cursor {
					cursor = "▸ "
					style = v.styles.ListItemSelected
				}
				// Show star for favorites
				star := "  "
				if v.favorites[topic] {
					star = "★ "
				}
				s += fmt.Sprintf("%s%s%s\n", cursor, lipgloss.NewStyle().Foreground(lipgloss.Color("226")).Render(star), style.Render(topic))
			}

			if len(topics) > maxVisible {
				s += fmt.Sprintf("\n%s", v.styles.Subtitle.Render(
					fmt.Sprintf("Showing %d-%d of %d topics", start+1, end, len(topics)),
				))
			}
		}
	}

	// Help
	helpText := "↑/k: up • ↓/j: down • /: filter • f: favorite • esc: back"
	if v.selectable {
		helpText = "↑/k: up • ↓/j: down • /: filter • f: favorite • enter: select • esc: back"
	}
	if v.filtering {
		helpText = "type to filter • enter: apply • esc: clear"
	}
	help := v.styles.Help.Render(helpText)
	s += "\n" + help

	return lipgloss.NewStyle().Padding(1, 2).Render(s)
}

// SelectedTopic returns the currently selected topic
func (v TopicsView) SelectedTopic() string {
	topics := v.getDisplayTopics()
	if len(topics) > 0 && v.cursor < len(topics) {
		return topics[v.cursor]
	}
	return ""
}
