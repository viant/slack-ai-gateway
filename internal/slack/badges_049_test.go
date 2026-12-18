package slack

import (
	"strings"
	"testing"
)

func TestBadgesThroughHTTPAndDurableSlack049(t *testing.T) {
	content := reportContent047(t, []map[string]any{
		{"id": "before", "kind": "markdownBlock", "markdown": "Before badges 049."},
		{"id": "badges", "kind": "badgesBlock", "title": "Checks 049", "datasetRef": "checks", "items": []any{
			map[string]any{"id": "launch", "label": "Launch", "valueField": "launch"},
			map[string]any{"id": "capture", "label": "Capture", "valueField": "capture"},
			map[string]any{"id": "verdict", "label": "Verdict", "valueField": "verdict"},
		}},
		{"id": "after", "kind": "markdownBlock", "markdown": "After badges 049."},
	}, reportDataset047{"checks", []map[string]any{{"launch": "running", "capture": "success", "verdict": "unknown_visual"}}})
	body := reportBody047(deliverReportText047(t, content))
	prev := -1
	for _, want := range []string{"Before badges 049.", "#### Checks 049", "- **Launch:** running", "- **Capture:** success", "- **Verdict:** unknown\\_visual", "After badges 049."} {
		at := strings.Index(body, want)
		if at <= prev || strings.Count(body, want) != 1 {
			t.Fatalf("missing, duplicated or reordered %q: %s", want, body)
		}
		prev = at
	}
	if strings.Contains(body, "could not be presented") || strings.Contains(body, "forge-") {
		t.Fatal("supported badges caused an omission or leaked report source")
	}
}
