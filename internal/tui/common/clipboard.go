package common

import (
	"encoding/base64"
	"fmt"
	"io"
	"os"
)

// CopyToClipboard copies text to the system clipboard using OSC 52 escape sequence.
// This works across SSH sessions and modern terminals (iTerm2, kitty, alacritty, etc.)
func CopyToClipboard(text string) error {
	return copyToClipboardOSC52(os.Stdout, text)
}

func copyToClipboardOSC52(w io.Writer, text string) error {
	// OSC 52 sequence: ESC ] 52 ; c ; <base64-encoded-text> BEL
	encoded := base64.StdEncoding.EncodeToString([]byte(text))
	_, err := fmt.Fprintf(w, "\033]52;c;%s\a", encoded)
	return err
}
