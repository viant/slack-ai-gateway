package gateway

import "strings"

// conversationTitle seeds a new conversation without changing its full query.
func conversationTitle(query string) string {
	title := strings.Join(strings.Fields(query), " ")
	const limit = 200
	runes := []rune(title)
	if len(runes) > limit {
		return string(runes[:limit-1]) + "…"
	}
	return title
}
