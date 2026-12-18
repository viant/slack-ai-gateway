package slack

import (
	"encoding/json"
	"strings"
	"testing"
)

// Independently authored values and expected cells exercise the new text-only
// formats through the real HTTP, presenter, durable outbox and Slack SDK path.
func textFormatsContent048(t *testing.T) string {
	t.Helper()
	return reportContent047(t, []map[string]any{
		{"id": "formattedTable", "kind": "tableBlock", "title": "048 formatted values", "datasetRef": "formattedRows", "columns": []any{
			map[string]any{"key": "rate", "label": "Rate", "format": "percentFraction2"},
			map[string]any{"key": "money", "label": "Money", "format": "currency2"},
			map[string]any{"key": "rounded", "label": "Rounded", "format": "number0"},
			map[string]any{"key": "one", "label": "One place", "format": "number1"},
			map[string]any{"key": "two", "label": "Two places", "format": "number2"},
			map[string]any{"key": "grouped", "label": "Grouped", "format": "number"},
			map[string]any{"key": "precise", "label": "Five places", "format": "number5"},
			map[string]any{"key": "identifier", "label": "Raw ID", "format": "id"},
		}},
		{"id": "formattedMetric", "kind": "kpiBlock", "title": "048 formatted metrics", "datasetRef": "metricRows", "valueField": "rate", "valueLabel": "048 primary", "valueFormat": "percentFraction2", "secondaryField": "money", "secondaryLabel": "048 secondary", "secondaryFormat": "currency2"},
	}, reportDataset047{"formattedRows", []map[string]any{
		{"rate": json.Number("0.125"), "money": json.Number("1234.5"), "rounded": json.Number("1234.5"), "one": 1234, "two": json.Number("1234.5"), "grouped": 901214, "precise": json.Number("1234.567891"), "identifier": json.Number("9007199254740993")},
		{"rate": json.Number("0.25"), "money": 10, "rounded": json.Number("999.4"), "one": json.Number("1234.26"), "two": json.Number("1234.567"), "grouped": json.Number("901214.123456"), "precise": json.Number("1234.5"), "identifier": "0001234"},
	}}, reportDataset047{"metricRows", []map[string]any{{"rate": json.Number("0.125"), "money": json.Number("1234.5")}}})
}

func expectedTextTable048() [][]string {
	return [][]string{
		{"Rate", "Money", "Rounded", "One place", "Two places", "Grouped", "Five places", "Raw ID"},
		{"12.50%", "$1,234.50", "1,235", "1,234.0", "1,234.5", "901,214", "1,234.56789", "9007199254740993"},
		{"25.00%", "$10.00", "999", "1,234.3", "1,234.57", "901,214.123", "1,234.5", "0001234"},
	}
}

func TestTextFormatsThroughHTTPAndDurableSlack048(t *testing.T) {
	body := reportBody047(deliverReportText047(t, textFormatsContent048(t)))
	previous := -1
	for _, cells := range expectedTextTable048() {
		row := "| " + strings.Join(cells, " | ") + " |"
		at := strings.Index(body, row)
		if strings.Count(body, row) != 1 || at <= previous {
			t.Fatalf("formatted table row lost, changed, duplicated or reordered: %q\n%s", row, body)
		}
		previous = at
	}
	for _, value := range []string{"**048 primary:** 12.50%", "**048 secondary:** $1,234.50"} {
		if strings.Count(body, value) != 1 || strings.Index(body, value) <= previous {
			t.Errorf("formatted KPI field lost, duplicated or reordered: %q", value)
		}
		previous = strings.Index(body, value)
	}
	if strings.Contains(body, "could not be presented") || strings.Contains(body, "forge-") || strings.Contains(body, "9,007,199,254,740,993") {
		t.Fatal("supported formats introduced an omission, raw report or grouped identifier")
	}
}

func TestUnsupportedDateRemainsAtomicThroughDurableSlack048(t *testing.T) {
	content := reportContent047(t, []map[string]any{
		{"id": "retainedBefore", "kind": "tableBlock", "title": "048 retained table", "datasetRef": "retainedRows", "columns": []any{map[string]any{"key": "marker", "label": "Retained marker"}}},
		{"id": "omittedTable", "kind": "tableBlock", "title": "OMITTED-DATE048-TITLE", "datasetRef": "dateRows", "columns": []any{
			map[string]any{"key": "marker", "label": "OMITTED-DATE048-COLUMN"}, map[string]any{"key": "when", "label": "Date", "format": "date"},
		}},
		{"id": "omittedKPI", "kind": "kpiBlock", "title": "OMITTED-DATE048-KPI", "datasetRef": "dateRows", "valueField": "amount", "valueLabel": "OMITTED-DATE048-PRIMARY", "valueFormat": "number0", "secondaryField": "when", "secondaryLabel": "OMITTED-DATE048-SECONDARY", "secondaryFormat": "date"},
		{"id": "retainedAfter", "kind": "kpiBlock", "title": "048 retained KPI", "datasetRef": "retainedRows", "valueField": "amount", "valueLabel": "048 retained KPI", "valueFormat": "number1"},
	}, reportDataset047{"retainedRows", []map[string]any{{"marker": "RETAINED-048-ROW", "amount": 1234}}},
		reportDataset047{"dateRows", []map[string]any{{"marker": "OMITTED-DATE048-ROW", "when": "2026-12-18", "amount": json.Number("1234.5")}}})
	body := reportBody047(deliverReportText047(t, content))
	for _, text := range []string{"#### 048 retained table", "| RETAINED-048-ROW |", "**048 retained KPI:** 1,234.0", "Before the synthetic report.", "After the synthetic report."} {
		if strings.Count(body, text) != 1 {
			t.Errorf("valid content lost or duplicated beside unsupported date: %q", text)
		}
	}
	if strings.Contains(body, "OMITTED-DATE048-") || strings.Contains(body, "2026-12-18") || strings.Contains(body, "forge-") {
		t.Fatalf("unsupported date leaked a partial table, primary KPI or raw report:\n%s", body)
	}
	if strings.Count(body, "could not be presented in Slack.") != 1 || strings.Index(body, "RETAINED-048-ROW") >= strings.Index(body, "**048 retained KPI:") {
		t.Fatal("unsupported formats changed the aggregate warning or surviving element order")
	}
}
