package cli

import "github.com/viant/slack-ai-gateway/internal/buildinfo"

// SetVersion initializes the CLI version before executing commands.
func SetVersion(value string) {
	buildinfo.SetVersion(value)
}
