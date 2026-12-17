package gateway

import (
	"encoding/json"
	"regexp"
	"strings"
	"unicode/utf8"
)

// DeliveryDiagnostics is the versioned, bounded content portion of a publication
// observation. Its JSON is scrubbed by the content retention policy. Missing
// native facts remain absent; no complete HTTP body or upstream error is retained.
type DeliveryDiagnostics struct {
	Version       int                            `json:"version"`
	Summary       string                         `json:"summary,omitempty"`
	Messages      []string                       `json:"messages,omitempty"`
	Errors        []DeliveryDiagnosticError      `json:"errors,omitempty"`
	Warnings      []string                       `json:"warnings,omitempty"`
	Needed        string                         `json:"needed,omitempty"`
	Provided      string                         `json:"provided,omitempty"`
	ErrorMessages []string                       `json:"error_messages,omitempty"`
	Cause         *DeliveryCauseDiagnostics      `json:"cause,omitempty"`
	Receipt       *DeliveryReceiptDiagnostics    `json:"receipt,omitempty"`
	Transport     *DeliveryTransportDiagnostics  `json:"transport,omitempty"`
	JSON          *DeliveryJSONDiagnostics       `json:"json,omitempty"`
	RetryAfter    *DeliveryRetryDiagnostics      `json:"retry_after,omitempty"`
	Shortening    *DeliveryShorteningDiagnostics `json:"shortening,omitempty"`
	Recovery      *DeliveryRecoveryDiagnostics   `json:"recovery,omitempty"`
	Truncated     bool                           `json:"truncated,omitempty"`
	Redacted      bool                           `json:"redacted,omitempty"`
}

// DeliveryDiagnosticError preserves the native Slack SDK error union without
// depending on the Slack library from the gateway or the storage layer.
type DeliveryDiagnosticError struct {
	Code             string `json:"code,omitempty"`
	Message          string `json:"message,omitempty"`
	Pointer          string `json:"pointer,omitempty"`
	RelatedComponent string `json:"related_component,omitempty"`
	Error            string `json:"error,omitempty"`
	User             string `json:"user,omitempty"`
	OK               *bool  `json:"ok,omitempty"`
}

// A prerequisite can fail in its own native operation before chat.postMessage.
// Its context is separate from the logical outbox operation and workflow stage.
type DeliveryCauseDiagnostics struct {
	Operation string `json:"operation,omitempty"`
	Phase     string `json:"phase,omitempty"`
	Stage     string `json:"stage,omitempty"`
	Category  string `json:"category,omitempty"`
}

type DeliveryReceiptDiagnostics struct {
	ExpectedChannelID string `json:"expected_channel_id,omitempty"`
	ExpectedThreadTS  string `json:"expected_thread_ts,omitempty"`
	ExpectedMessageTS string `json:"expected_message_ts,omitempty"`
	ChannelID         string `json:"channel_id,omitempty"`
	MessageTS         string `json:"message_ts,omitempty"`
	ThreadTS          string `json:"thread_ts,omitempty"`
}

type DeliveryTransportDiagnostics struct {
	Type      string `json:"type,omitempty"`
	Operation string `json:"operation,omitempty"`
	Network   string `json:"network,omitempty"`
	Timeout   bool   `json:"timeout,omitempty"`
	Temporary bool   `json:"temporary,omitempty"`
}

type DeliveryJSONDiagnostics struct {
	Offset int64  `json:"offset,omitempty"`
	Struct string `json:"struct,omitempty"`
	Field  string `json:"field,omitempty"`
	Type   string `json:"type,omitempty"`
	Value  string `json:"value,omitempty"`
}

type DeliveryRetryDiagnostics struct {
	Value    string `json:"value,omitempty"`
	Function string `json:"function,omitempty"`
}

type DeliveryShorteningDiagnostics struct {
	FromCharacters int `json:"from_characters"`
	ToCharacters   int `json:"to_characters"`
}

// DeliveryRecoveryDiagnostics describes a lossless replacement of one source.
// The durable parent links retain ancestry after indices move or details expire.
type DeliveryRecoveryDiagnostics struct {
	Mode                    string `json:"mode"`
	SourceOutgoingMessageID int64  `json:"source_outgoing_message_id"`
	ReplacementParts        int    `json:"replacement_parts"`
	FirstPartIndex          int    `json:"first_part_index"`
	LastPartIndex           int    `json:"last_part_index"`
	ParentOutgoingMessageID int64  `json:"parent_outgoing_message_id,omitempty"`
	SplitDepth              int    `json:"split_depth"`
	MaxSplitDepth           int    `json:"max_split_depth"`
	Reason                  string `json:"reason,omitempty"`
}

func RecoveryDiagnostics(source SlackOutgoingMessage, replacement *DeliveryReplacement) *DeliveryRecoveryDiagnostics {
	if !replacement.Expands() {
		return nil
	}
	return &DeliveryRecoveryDiagnostics{Mode: string(replacement.Mode), SourceOutgoingMessageID: source.ID,
		ParentOutgoingMessageID: source.ParentOutgoingMessageID, SplitDepth: source.MarkdownSplitDepth,
		MaxSplitDepth: replacement.MaxSplitDepth, Reason: replacement.Reason,
		ReplacementParts: len(replacement.Parts), FirstPartIndex: source.Part + 1, LastPartIndex: source.Part + len(replacement.Parts)}
}

const maxDeliveryDiagnosticBytes = 32 * 1024

var deliveryCredentialPatterns = []struct {
	pattern *regexp.Regexp
	replace string
}{
	{regexp.MustCompile(`(?im)(\b(?:authorization|proxy-authorization|cookie|set-cookie)\s*[:=]\s*)[^\r\n]+`), "${1}[REDACTED]"},
	{regexp.MustCompile(`(?i)\b(?:xox[a-z](?:\.[a-z0-9]+)?|xapp)-[a-z0-9._-]+`), "[REDACTED]"},
	{regexp.MustCompile(`\beyJ[a-zA-Z0-9_-]+\.[a-zA-Z0-9_-]+\.[a-zA-Z0-9_-]+`), "[REDACTED]"},
	{regexp.MustCompile(`(?i)(\b(?:bearer|basic)\s+)[a-z0-9+/_=.~-]+`), "${1}[REDACTED]"},
	{regexp.MustCompile(`(?i)([a-z][a-z0-9+.-]*://)[^/\s@]+@`), "${1}[REDACTED]@"},
	{regexp.MustCompile(`(?i)((?:["']?)(?:access[_-]?token|refresh[_-]?token|id[_-]?token|token|password|passwd|client[_-]?secret|secret|authorization|cookie|session[_-]?(?:value|id)|api[_-]?key)(?:["']?)\s*[:=]\s*)(?:"[^"]*"|'[^']*')`), "${1}[REDACTED]"},
	{regexp.MustCompile(`(?i)((?:["']?)(?:access[_-]?token|refresh[_-]?token|id[_-]?token|token|password|passwd|client[_-]?secret|secret|authorization|cookie|session[_-]?(?:value|id)|api[_-]?key)(?:["']?)\s*[:=]\s*)[^\s"'&,;<>}]+`), "${1}[REDACTED]"},
}

type deliveryDiagnosticScrubber struct {
	remaining int
	redacted  bool
	truncated bool
}

func (s *deliveryDiagnosticScrubber) text(value string) string {
	for _, rule := range deliveryCredentialPatterns {
		clean := rule.pattern.ReplaceAllString(value, rule.replace)
		s.redacted = s.redacted || clean != value
		value = clean
	}
	valid := strings.ToValidUTF8(value, "\uFFFD")
	s.truncated = s.truncated || valid != value
	value = valid
	limit := min(2048, s.remaining)
	if len(value) > limit {
		s.truncated = true
		for limit > 0 && !utf8.RuneStart(value[limit]) {
			limit--
		}
		value = value[:limit]
	}
	s.remaining -= len(value)
	return value
}

func (s *deliveryDiagnosticScrubber) texts(values []string) []string {
	if values == nil {
		return nil
	}
	n := min(len(values), 16)
	s.truncated = s.truncated || n != len(values)
	result := make([]string, n)
	for i := range result {
		result[i] = s.text(values[i])
	}
	return result
}

func safeDeliveryDiagnostics(in *DeliveryDiagnostics, budget int) *DeliveryDiagnostics {
	if in == nil {
		return nil
	}
	s := &deliveryDiagnosticScrubber{remaining: budget, redacted: in.Redacted, truncated: in.Truncated}
	out := *in
	out.Version = 1
	out.Summary = s.text(in.Summary)
	out.Messages, out.Warnings = s.texts(in.Messages), s.texts(in.Warnings)
	out.Needed, out.Provided = s.text(in.Needed), s.text(in.Provided)
	out.ErrorMessages = s.texts(in.ErrorMessages)
	if in.Cause != nil {
		c := *in.Cause
		c.Operation, c.Phase, c.Stage, c.Category = s.text(c.Operation), s.text(c.Phase), s.text(c.Stage), s.text(c.Category)
		out.Cause = &c
	}
	if in.Errors != nil {
		n := min(len(in.Errors), 16)
		s.truncated = s.truncated || n != len(in.Errors)
		out.Errors = make([]DeliveryDiagnosticError, n)
		for i, e := range in.Errors[:n] {
			out.Errors[i] = DeliveryDiagnosticError{Code: s.text(e.Code), Message: s.text(e.Message), Pointer: s.text(e.Pointer), RelatedComponent: s.text(e.RelatedComponent), Error: s.text(e.Error), User: s.text(e.User)}
			if e.OK != nil {
				v := *e.OK
				out.Errors[i].OK = &v
			}
		}
	}
	if in.Receipt != nil {
		r := *in.Receipt
		r.ExpectedChannelID, r.ExpectedThreadTS, r.ExpectedMessageTS = s.text(r.ExpectedChannelID), s.text(r.ExpectedThreadTS), s.text(r.ExpectedMessageTS)
		r.ChannelID, r.MessageTS, r.ThreadTS = s.text(r.ChannelID), s.text(r.MessageTS), s.text(r.ThreadTS)
		out.Receipt = &r
	}
	if in.Transport != nil {
		t := *in.Transport
		t.Type, t.Operation, t.Network = s.text(t.Type), s.text(t.Operation), s.text(t.Network)
		out.Transport = &t
	}
	if in.JSON != nil {
		j := *in.JSON
		j.Struct, j.Field, j.Type, j.Value = s.text(j.Struct), s.text(j.Field), s.text(j.Type), s.text(j.Value)
		out.JSON = &j
	}
	if in.RetryAfter != nil {
		r := *in.RetryAfter
		r.Value, r.Function = s.text(r.Value), s.text(r.Function)
		out.RetryAfter = &r
	}
	if in.Shortening != nil {
		r := *in.Shortening
		out.Shortening = &r
	}
	if in.Recovery != nil {
		r := *in.Recovery
		r.Mode = s.text(r.Mode)
		r.Reason = s.text(r.Reason)
		out.Recovery = &r
	}
	out.Redacted, out.Truncated = s.redacted, s.truncated
	return &out
}

// SafeDeliveryDiagnostics detaches and bounds selected native facts before they
// leave the adapter. It never retains or mutates caller-owned slices or pointers.
func SafeDeliveryDiagnostics(in *DeliveryDiagnostics) *DeliveryDiagnostics {
	return safeDeliveryDiagnostics(in, maxDeliveryDiagnosticBytes/2)
}

// DeliveryResultDiagnostics gives durable history and logs the same selected
// observation. Workflow decisions and next-attempt dates remain with the writer.
func DeliveryResultDiagnostics(result DeliveryResult) *DeliveryDiagnostics {
	d := SafeDeliveryDiagnostics(result.Diagnostics)
	if d == nil {
		d = &DeliveryDiagnostics{Version: 1}
	}
	if d.Summary != "" {
		return d
	}
	switch {
	case result.Replacement != nil && result.Replacement.Mode == ReplacementMarkdownSplit:
		d.Summary = "Full response scheduled as smaller Markdown parts after Slack rejected Markdown."
	case result.Replacement != nil && result.Replacement.Mode == ReplacementPlainFallback:
		d.Summary = "Full response scheduled as plain text after Slack rejected Markdown."
	case result.Replacement != nil && result.Replacement.Mode == ReplacementShorten:
		d.Summary = "Response shortened after Slack rejected its size."
	case result.Code == "interrupted":
		d.Summary = "Publication was interrupted before its result was recorded; delivery is uncertain."
	case result.Outcome == DeliveryOutcomeNotSent:
		d.Summary = "No Slack message request was sent."
	case result.Outcome == DeliveryOutcomeUnknown:
		d.Summary = "Slack did not confirm whether the message was accepted."
	case result.Outcome == DeliveryOutcomeRejected:
		d.Summary = "Slack explicitly rejected the publication."
	case result.Outcome == DeliveryOutcomeDelivered:
		d.Summary = "Slack confirmed publication."
	}
	return d
}

// DeliveryDiagnosticsJSON produces valid JSON small enough for MySQL TEXT even
// when control characters expand during JSON encoding. Truncation is explicit.
func DeliveryDiagnosticsJSON(in DeliveryDiagnostics) string {
	for budget := maxDeliveryDiagnosticBytes / 2; ; budget /= 2 {
		out := safeDeliveryDiagnostics(&in, budget)
		out.Truncated = out.Truncated || budget < maxDeliveryDiagnosticBytes/2
		data, _ := json.Marshal(out) // This closed contract contains only JSON scalar types.
		if len(data) <= maxDeliveryDiagnosticBytes {
			return string(data)
		}
	}
}
