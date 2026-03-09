# Lazy Kafka

A terminal UI for Apache Kafka, inspired by lazygit and lazydocker. Quickly browse topics, produce messages, consume in real-time, and manage consumer groups without leaving your terminal.

## Features

### Connection Management
- Save multiple broker configurations with authentication (SASL/TLS)
- Quick connect to previously saved brokers
- Connection health indicator showing cluster status

### Producer
- Send messages to any topic with optional keys and headers
- **Template Variables**: Use dynamic values in messages:
  - `{{uuid}}` - Random UUID v4
  - `{{timestamp}}` - Unix timestamp (seconds)
  - `{{timestamp_ms}}` - Unix timestamp (milliseconds)
  - `{{date}}` - Current date (YYYY-MM-DD)
  - `{{datetime}}` - ISO 8601 datetime
  - `{{time}}` - Current time (HH:MM:SS)
  - `{{random}}` - Random number 0-999999
  - `{{random:N}}` - Random number 0 to N
- **Batch Send**: Send multiple messages at once, each with unique template values
- Save and manage request templates

### Consumer
- Real-time message consumption with auto-scroll
- **Message Detail View**: Press `enter` on any message for full-screen view
  - JSON syntax highlighting with color-coded keys, strings, numbers, booleans
  - Scroll through large messages with `J`/`K`
  - Navigate between messages with `j`/`k`
  - Copy message value with `y`
- **Filtering**: Search messages by key, value, or headers
  - `key:search` - Filter by message key
  - `value:search` - Filter by message value
  - `header:search` - Filter by header key/value
  - Or search all fields at once
- **Pause/Resume**: Temporarily pause consumption without disconnecting
- **Export**: Save consumed messages to JSONL files
- **Copy to Clipboard**: Copy message values using OSC 52 (works over SSH)
- Configurable offset reset (earliest/latest)
- Default consumer group per broker

### Topic Management
- Browse all topics with real-time filtering
- **Favorites**: Star frequently used topics (sorted to top)
- View topic details

### Consumer Groups
- List all consumer groups with state indicators
- View partition lag details (current offset, end offset, lag)
- Reset consumer group offsets (earliest, latest, or specific offset)

### Fetch
- Fetch specific messages by partition and offset
- View message details including headers and timestamps

### General
- **Help Overlay**: Press `?` anywhere for keyboard shortcuts
- **Breadcrumb Navigation**: Always know where you are
- Vim-style navigation (j/k for up/down)
- Responsive terminal UI

## Installation

```bash
go install github.com/HunterGalloway-dev/lazy-kafka@latest
```

Or build from source:

```bash
git clone https://github.com/HunterGalloway-dev/lazy-kafka.git
cd lazy-kafka
go build -o lazy-kafka .
```

### Prerequisites

- Go 1.21 or later
- librdkafka (required by confluent-kafka-go)

On macOS:
```bash
brew install librdkafka
```

On Ubuntu/Debian:
```bash
apt-get install librdkafka-dev
```

## Usage

```bash
lazy-kafka
```

### Keyboard Shortcuts

#### Global
| Key | Action |
|-----|--------|
| `?` | Show help |
| `esc` | Go back / Cancel |
| `q` | Quit |
| `tab` | Next field |

#### Navigation
| Key | Action |
|-----|--------|
| `j` / `↓` | Move down |
| `k` / `↑` | Move up |
| `enter` | Select / Confirm |
| `/` | Filter |

#### Producer
| Key | Action |
|-----|--------|
| `enter` | Send message |
| `b` | Batch send |
| `s` | Save request |
| `n` | New request |
| `d` | Delete request |

#### Consumer
| Key | Action |
|-----|--------|
| `enter` | Open message detail view |
| `p` | Pause/Resume |
| `s` | Toggle auto-scroll |
| `c` | Clear messages |
| `e` | Export to file |
| `y` | Copy last message |
| `g` | Go to top |
| `G` | Go to bottom |

#### Message Detail View
| Key | Action |
|-----|--------|
| `j` / `k` | Previous / Next message |
| `J` / `K` | Scroll down / up within message |
| `y` | Copy message value |
| `esc` | Return to message list |

#### Topics
| Key | Action |
|-----|--------|
| `f` | Toggle favorite |
| `/` | Filter topics |

## Configuration

Configuration is stored in `~/.config/lazy-kafka/`:

- `config.json` - Broker connections and settings
- `requests/` - Saved producer request templates
- `exports/` - Exported message files

## License

MIT
