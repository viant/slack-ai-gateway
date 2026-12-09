package gateway

import (
	"net/url"
	"regexp"
	"strings"

	"github.com/viant/forge/backend/authoring/markdown"
)

// Consume other inline destinations too, so examples inside their titles cannot
// be mistaken for another link. This is not a general Markdown renderer.
const bareLinkDestination = `[^()\s<>]*(?:\([^()\s<>]*\)[^()\s<>]*)*`

var resourceLinkDestination = regexp.MustCompile(`^\(\s*(?:<([^<>\r\n]+)>|(` + bareLinkDestination + `))(?:\s+(?:"(?:[^"\\]|\\.)*"|'(?:[^'\\]|\\.)*'|\([^()]*\)))?\s*\)`)

var resourceLinkBlankLine = regexp.MustCompile(`\r?\n[ \t]*\r?\n`)

// qualifyGeneratedFileLinks changes only the delivery copy, before chunking and
// outbox persistence. The backend base is supplied by the adapter; URL reference
// resolution would incorrectly discard its deployment prefix for /v1 paths.
func qualifyGeneratedFileLinks(text, baseURL string) string {
	baseURL = strings.TrimRight(baseURL, "/")
	if baseURL == "" || !strings.Contains(text, "/v1/api/generated-files/") && !strings.Contains(text, "/v1/files/") {
		return text
	}
	// Keep source offsets while asking the native scanner which syntax is prose.
	// Only syntax bytes are inspected, so an original NUL cannot be a bracket or
	// fence marker. Scanning the source keeps labels intact around inline code.
	prose, _ := markdown.TransformText(text, func(value string) (string, error) {
		return strings.Repeat("\x00", len(value)), nil
	})
	var output strings.Builder
	type label struct {
		start int
		image bool
	}
	var labels []label
	imageDepth, written := 0, 0
	for i := 0; i < len(text); i++ {
		if i == 0 || text[i-1] == '\n' {
			marker := i
			for marker < len(text) && text[marker] == ' ' && marker-i < 3 {
				marker++
			}
			if marker+2 < len(text) && prose[marker] != '\x00' && (text[marker] == '`' || text[marker] == '~') && text[marker+1] == text[marker] && text[marker+2] == text[marker] {
				// Labels cannot continue across a native-excluded fence boundary.
				labels, imageDepth = nil, 0
			}
			if prose[i] == '\x00' {
				end := strings.IndexByte(text[i:], '\n')
				if end < 0 {
					end = len(text) - i
				}
				if strings.HasPrefix(text[i:], "    ") || text[i] == '\t' || strings.Trim(text[i:i+end], " \t\r") == "" {
					i += end
					labels, imageDepth = nil, 0
					continue
				}
			}
		}
		if prose[i] != '\x00' {
			continue
		}
		switch text[i] {
		case '\\':
			i++ // Escaped brackets are literal Markdown, not link boundaries.
		case '[':
			image := i > 0 && text[i-1] == '!' && !markdownEscaped(text, i-1)
			labels = append(labels, label{start: i, image: image})
			if image {
				imageDepth++
			}
		case ']':
			if len(labels) == 0 {
				continue
			}
			opening := labels[len(labels)-1]
			labels = labels[:len(labels)-1]
			image := opening.image
			if image {
				imageDepth--
			}
			if i+1 == len(text) {
				continue
			}
			if text[i+1] == ':' {
				lineStart := strings.LastIndexByte(text[:opening.start], '\n') + 1
				if opening.start-lineStart <= 3 && strings.Trim(text[lineStart:opening.start], " ") == "" {
					// Skip the reference definition, including its title.
					end := strings.IndexByte(text[i:], '\n')
					if end < 0 {
						i = len(text) - 1
						continue
					}
					i += end
					continue
				}
			}
			if text[i+1] != '(' {
				continue
			}
			match := resourceLinkDestination.FindStringSubmatchIndex(text[i+1:])
			if match == nil {
				continue
			}
			if resourceLinkBlankLine.MatchString(text[i+1 : i+1+match[1]]) {
				i += match[1]
				continue
			}
			start, end := match[2], match[3] // Angle-delimited, or bare.
			if start < 0 {
				start, end = match[4], match[5]
			}
			destination := text[i+1+start : i+1+end]
			if !image && imageDepth == 0 {
				qualified := ""
				if isGeneratedDownload(destination) {
					qualified = baseURL + destination
				} else if download, ok := uploadedFileDownload(destination); ok {
					qualified = baseURL + download
				}
				if qualified != "" {
					start, end = start+i+1, end+i+1
					output.WriteString(text[written:start])
					output.WriteString(qualified)
					written = end
				}
			}
			i += match[1]
		}
	}
	if written == 0 {
		return text
	}
	output.WriteString(text[written:])
	return output.String()
}

// Only Core's relative authenticated file route needs the native raw download
// parameter. AG-UI attachment references retain their original URI unchanged.
func uploadedFileDownload(destination string) (string, bool) {
	const prefix = "/v1/files/"
	if !strings.HasPrefix(destination, prefix) {
		return "", false
	}
	u, err := url.Parse(destination)
	if err != nil || u.IsAbs() || u.Host != "" {
		return "", false
	}
	id := strings.TrimPrefix(u.EscapedPath(), prefix)
	if id == "" || id == "." || id == ".." || strings.Contains(id, "/") {
		return "", false
	}
	query, err := url.ParseQuery(u.RawQuery)
	if err != nil || len(query["conversationId"]) != 1 || strings.TrimSpace(query.Get("conversationId")) == "" {
		return "", false
	}
	query.Set("raw", "1")
	u.RawQuery = query.Encode()
	return u.String(), true
}

func isGeneratedDownload(destination string) bool {
	const prefix = "/v1/api/generated-files/"
	if !strings.HasPrefix(destination, prefix) {
		return false
	}
	path := destination[len(prefix):]
	if end := strings.IndexAny(path, "?#"); end >= 0 {
		path = path[:end]
	}
	// IDs stay opaque: do not decode, clean paths or impose UUID validation.
	id, found := strings.CutSuffix(path, "/download")
	return found && id != "" && !strings.Contains(id, "/")
}

func markdownEscaped(text string, offset int) bool {
	backslashes := 0
	for offset--; offset >= 0 && text[offset] == '\\'; offset-- {
		backslashes++
	}
	return backslashes%2 != 0
}
