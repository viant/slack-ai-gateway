package slack

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	sdk "github.com/slack-go/slack"
	"github.com/viant/slack-ai-gateway/internal/gateway"
)

const elicitationAllFields = `{"type":"object","title":"A form","description":"Form instructions.","properties":{
 "tekst Żółć":{"type":"string","title":"Message","description":"Text hint.","default":"hello","maxLength":12},
 "count":{"type":"integer","default":0,"minimum":0,"maximum":10},
 "enabled":{"type":"boolean","default":false},
 "choice":{"type":"string","enum":["raw_a",""],"enumNames":["Shown A","Empty value"]},
 "channels":{"type":"array","items":{"oneOf":[{"const":"v1","title":"First"},{"const":"v2","title":"Second"}]},"default":["v2"],"maxItems":2},
 "day":{"type":"string","format":"date","default":"2026-12-09"},
 "optional":{"type":"string","default":"clear me"},
 "decimal":{"type":"number","default":0.25,"minimum":-0.5,"maximum":10.5}
 },"required":["tekst Żółć","count","enabled","channels"]}`

func elicitationTestData(schema string) gateway.ElicitationViewData {
	raw := json.RawMessage(schema)
	return gateway.ElicitationViewData{Reference: `{"jobId":1,"elicitationId":"native-form"}`, SchemaHash: gateway.ElicitationSchemaHash(raw),
		URL: "https://agent.example/prefix/conversation/c", Request: gateway.Elicitation{ID: "native-form", Message: "Please provide these values.", Schema: raw}, State: "waiting"}
}

func elicitationInputs(view sdk.ModalViewRequest) map[string]*sdk.InputBlock {
	result := map[string]*sdk.InputBlock{}
	for _, block := range view.Blocks.BlockSet {
		if input, ok := block.(*sdk.InputBlock); ok {
			result[input.Label.Text] = input
		}
	}
	return result
}

func elicitationStateFor(form *elicitationForm, fields map[string]sdk.BlockAction) map[string]map[string]sdk.BlockAction {
	values := map[string]map[string]sdk.BlockAction{}
	for _, field := range form.fields {
		if value, ok := fields[field.name]; ok {
			values[field.blockID()] = map[string]sdk.BlockAction{elicitationValueAction: value}
		}
	}
	return values
}

func TestElicitationFormNativeControlsAndLosslessValues(t *testing.T) {
	data := elicitationTestData(elicitationAllFields)
	form, err := compileElicitationForm(data.Request.Schema)
	if err != nil {
		t.Fatal(err)
	}
	if form.fields[0].name != "tekst Żółć" || form.fields[1].name != "count" {
		t.Fatal("producer field order changed")
	}
	view, err := form.view(data)
	if err != nil {
		t.Fatal(err)
	}
	inputs := elicitationInputs(view)
	if got := inputs["Message"].Element.(*sdk.PlainTextInputBlockElement); got.InitialValue != "hello" || got.MaxLength != 12 || !inputs["Message"].Optional {
		t.Fatalf("text control lost constraints/default or disallowed required empty text: %+v", got)
	}
	if got := inputs["count"].Element.(*sdk.NumberInputBlockElement); got.InitialValue != "0" || got.IsDecimalAllowed || got.MinValue != "0" || got.MaxValue != "10" || inputs["count"].Optional {
		t.Fatalf("integer control lost zero/default/bounds: %+v", got)
	}
	if got := inputs["enabled"].Element.(*sdk.SelectBlockElement); got.InitialOption == nil || got.InitialOption.Value != "o1" || got.InitialOption.Text.Text != "No" {
		t.Fatalf("false default not retained: %+v", got)
	}
	if got := inputs["choice"].Element.(*sdk.SelectBlockElement); got.Options[0].Text.Text != "Shown A" || got.Options[0].Value != "o0" {
		t.Fatal("choice label leaked into payload value")
	}
	if got := inputs["channels"].Element.(*sdk.MultiSelectBlockElement); len(got.InitialOptions) != 1 || got.InitialOptions[0].Value != "o1" || !inputs["channels"].Optional {
		t.Fatalf("array default or allowed empty selection lost: %+v", got)
	}
	if got := inputs["day"].Element.(*sdk.DatePickerBlockElement); got.InitialDate != "2026-12-09" {
		t.Fatalf("calendar date changed: %+v", got)
	}
	state := elicitationStateFor(form, map[string]sdk.BlockAction{
		"tekst Żółć": {Value: ""}, "count": {Value: "0"}, "enabled": {SelectedOption: sdk.OptionBlockObject{Value: "o1"}},
		"choice": {SelectedOption: sdk.OptionBlockObject{Value: "o1"}}, "day": {SelectedDate: "2026-12-09"},
		"decimal": {Value: "-0.25"},
	})
	raw, fieldErrors := form.decode(state, false)
	if len(fieldErrors) != 0 {
		t.Fatal(fieldErrors)
	}
	var decoded map[string]any
	if json.Unmarshal(raw, &decoded) != nil {
		t.Fatal("invalid serialized form")
	}
	want := map[string]any{"tekst Żółć": "", "count": float64(0), "enabled": false, "choice": "", "channels": []any{}, "day": "2026-12-09", "decimal": -0.25}
	if !reflect.DeepEqual(decoded, want) {
		t.Fatalf("false/zero/empty value or original name changed:\n got: %#v\nwant: %#v", decoded, want)
	}
	// A failed response is restored exactly; clearing an optional default does not
	// cause that default to be silently added to the retry.
	data.Response = raw
	restored, err := form.view(data)
	if err != nil {
		t.Fatal(err)
	}
	if got := elicitationInputs(restored)["optional"].Element.(*sdk.PlainTextInputBlockElement); got.InitialValue != "" {
		t.Fatal("cleared optional field was refilled from its original default")
	}
}

func TestElicitationInvitationOffersNativeCityForm(t *testing.T) {
	data := elicitationTestData(`{
		"type":"object",
		"properties":{
			"city":{"type":"string","title":"Choose a city","enum":["Warszawa","Kraków","Gdańsk"],"x-ui-order":10}
		},
		"required":["city"]
	}`)
	part := (&Source{}).ElicitationInvitation(data)
	if !strings.Contains(part.Blocks, "Fill in here") || !strings.Contains(part.Blocks, "Open full form") {
		t.Fatal("Agently's city schema must offer both form entry points")
	}
	form, err := compileElicitationForm(data.Request.Schema)
	if err != nil {
		t.Fatal(err)
	}
	view, err := form.view(data)
	if err != nil {
		t.Fatal(err)
	}
	options := elicitationInputs(view)["Choose a city"].Element.(*sdk.SelectBlockElement).Options
	state := elicitationStateFor(form, map[string]sdk.BlockAction{"city": {SelectedOption: *options[1]}})
	raw, fieldErrors := form.decode(state, false)
	if len(fieldErrors) != 0 || string(raw) != `{"city":"Kraków"}` {
		t.Fatalf("city selection changed: %s %v", raw, fieldErrors)
	}
}

func TestElicitationInvitationOffersNativeDropdownForNamedOptions(t *testing.T) {
	data := elicitationTestData(`{
		"type":"object",
		"properties":{
			"selections":{
				"type":"array","title":"Choose segments",
				"items":{"oneOf":[{"const":"Segment A | 123","title":"A"},{"const":"Segment B | 456","title":"B"},{"const":"Segment C | 789","title":"C"}]},
				"minItems":1,"uniqueItems":true,"default":[],"x-ui-order":10
			}
		},
		"required":["selections"]
	}`)
	part := (&Source{}).ElicitationInvitation(data)
	if !strings.Contains(part.Blocks, "Fill in here") || !strings.Contains(part.Blocks, "Open full form") {
		t.Fatal("Agently's static multi-select must offer both form entry points")
	}
	form, err := compileElicitationForm(data.Request.Schema)
	if err != nil {
		t.Fatal(err)
	}
	view, err := form.view(data)
	if err != nil {
		t.Fatal(err)
	}
	input := elicitationInputs(view)["Choose segments"]
	if input == nil {
		t.Fatal("multi-select input missing")
	}
	control, ok := input.Element.(*sdk.MultiSelectBlockElement)
	if !ok || input.Optional || len(control.InitialOptions) != 0 || len(control.Options) != 3 {
		t.Fatalf("expected a required multi-select with three choices and no preselection: %+v", input)
	}
	if raw, fieldErrors := form.decode(nil, false); raw != nil || fieldErrors[input.BlockID] == "" {
		t.Fatalf("empty required selection was accepted: %s %v", raw, fieldErrors)
	}
	state := elicitationStateFor(form, map[string]sdk.BlockAction{
		"selections": {SelectedOptions: []sdk.OptionBlockObject{*control.Options[0], *control.Options[2]}},
	})
	raw, fieldErrors := form.decode(state, false)
	if len(fieldErrors) != 0 || string(raw) != `{"selections":["Segment A | 123","Segment C | 789"]}` {
		t.Fatalf("selection values changed: %s %v", raw, fieldErrors)
	}
}

func TestElicitationFormRespectsNativeFieldOrder(t *testing.T) {
	form, err := compileElicitationForm(json.RawMessage(`{
		"type":"object",
		"properties":{
			"first_in_json":{"type":"string","x-ui-order":20},
			"first_in_form":{"type":"string","x-ui-order":10},
			"last_in_json":{"type":"string","x-ui-order":20}
		}
	}`))
	if err != nil {
		t.Fatal(err)
	}
	var order []string
	for _, field := range form.fields {
		order = append(order, field.name)
	}
	want := []string{"first_in_form", "first_in_json", "last_in_json"}
	if !reflect.DeepEqual(order, want) {
		t.Fatalf("field order = %v, want %v", order, want)
	}
}

func TestElicitationFormUnsupportedFeatureUsesWholeWebForm(t *testing.T) {
	for name, field := range map[string]string{
		"nested":                     `{"type":"object","properties":{"x":{"type":"string"}}}`,
		"invalid_order":              `{"type":"string","x-ui-order":"first"}`,
		"lookup":                     `{"type":"string","x-lookup":"remote"}`,
		"reference":                  `{"$ref":"#/$defs/value"}`,
		"union":                      `{"type":["string","null"]}`,
		"date_time":                  `{"type":"string","format":"date-time"}`,
		"pattern":                    `{"type":"string","pattern":"[A-Z]+"}`,
		"unrepresentable_default":    `{"type":"string","maxLength":2,"default":"long"}`,
		"null_choice":                `{"type":"string","enum":["a",null],"enumNames":["A","Other"]}`,
		"null_default":               `{"type":"string","default":null}`,
		"empty_option_label":         `{"type":"string","enum":["a"],"enumNames":[""]}`,
		"duplicate_options":          `{"type":"string","enum":["a","a"]}`,
		"unsupported_array_widget":   `{"type":"array","items":{"type":"string","enum":["a"]},"x-ui-widget":"lookup"}`,
		"tags_without_static_enum":   `{"type":"array","items":{"type":"string","oneOf":[{"const":"a","title":"A"}]},"x-ui-widget":"tags"}`,
		"multiple_item_minimum":      `{"type":"array","items":{"enum":["a","b"]},"minItems":2}`,
		"invalid_option_default":     `{"type":"string","enum":["a"],"default":"b"}`,
		"unsafe_integer_default":     `{"type":"integer","default":9007199254740992}`,
		"fractional_integer_default": `{"type":"integer","default":9007199254740991.1}`,
	} {
		t.Run(name, func(t *testing.T) {
			// The unsupported field is optional: it still cannot be silently dropped.
			data := elicitationTestData(`{"type":"object","properties":{"supported":{"type":"string"},"optional":` + field + `},"required":["supported"]}`)
			if _, err := compileElicitationForm(data.Request.Schema); err == nil {
				t.Fatal("unsupported field was admitted")
			}
			part := (&Source{}).ElicitationInvitation(data)
			if strings.Contains(string(part.Blocks), elicitationAction) || !strings.Contains(string(part.Blocks), "Open full form") || !strings.Contains(part.Text, data.URL) {
				t.Fatalf("whole form not routed to producer: %+v", part)
			}
		})
	}
}

func TestElicitationFormBoundsAndStableFieldIdentity(t *testing.T) {
	data := elicitationTestData(`{"type":"object","properties":{"integer":{"type":"integer"},"date":{"type":"string","format":"date"}},"required":["integer"]}`)
	form, err := compileElicitationForm(data.Request.Schema)
	if err != nil {
		t.Fatal(err)
	}
	for _, input := range []string{"9007199254740991", "-9007199254740991", "0", "1e3"} {
		if _, errs := form.decode(elicitationStateFor(form, map[string]sdk.BlockAction{"integer": {Value: input}}), false); len(errs) != 0 {
			t.Fatalf("safe integer %s rejected: %v", input, errs)
		}
	}
	for _, input := range []string{"9007199254740992", "-9007199254740992", "9007199254740991.1", "1.5", "NaN", "+Inf", "1e999", ""} {
		if _, errs := form.decode(elicitationStateFor(form, map[string]sdk.BlockAction{"integer": {Value: input}}), false); len(errs) == 0 {
			t.Fatalf("unrepresentable integer %s accepted", input)
		}
	}
	if _, errs := form.decode(elicitationStateFor(form, map[string]sdk.BlockAction{"integer": {Value: "0"}, "date": {SelectedDate: "2026-02-30"}}), false); len(errs) == 0 {
		t.Fatal("invalid calendar date accepted")
	}
	reordered, err := compileElicitationForm(json.RawMessage(`{"type":"object","properties":{"date":{"type":"string","format":"date"},"integer":{"type":"integer"}},"required":["integer"]}`))
	if err != nil || form.fields[0].blockID() != reordered.fields[1].blockID() || gateway.ElicitationSchemaHash(data.Request.Schema) != gateway.ElicitationSchemaHash(json.RawMessage(`{"type":"object","properties":{"date":{"type":"string","format":"date"},"integer":{"type":"integer"}},"required":["integer"]}`)) {
		t.Fatal("semantically identical producer property ordering changed field identity")
	}
	state := elicitationStateFor(form, map[string]sdk.BlockAction{"integer": {Value: "7"}, "date": {SelectedDate: "2026-12-09"}})
	if raw, errors := reordered.decode(state, false); len(errors) != 0 || string(raw) != `{"date":"2026-12-09","integer":7}` {
		t.Fatalf("reordered controls misinterpreted submitted values: %s %v", raw, errors)
	}
}

func TestElicitationInvitationNamesLimitsAndExternalMode(t *testing.T) {
	data := elicitationTestData(elicitationAllFields)
	data.DisplayName = "Example <@U1>"
	part := (&Source{}).ElicitationInvitation(data)
	if strings.Contains(part.Text, "<@U1>") || !strings.Contains(part.Text, "Example &lt;@U1&gt;") || !strings.Contains(string(part.Blocks), "Fill in here") {
		t.Fatal("personalized invitation expanded a mention or lost the Slack option")
	}
	data.Request.Mode = "url"
	if got := (&Source{}).ElicitationInvitation(data); strings.Contains(string(got.Blocks), "Fill in here") || !strings.Contains(string(got.Blocks), "Open full form") {
		t.Fatal("URL-mode elicitation was mapped to a form")
	}
	data.Request.Mode = "form"
	data.Request.Status = "future_input_state"
	if got := (&Source{}).ElicitationInvitation(data); strings.Contains(string(got.Blocks), "Fill in here") || !strings.Contains(string(got.Blocks), "Open full form") {
		t.Fatal("future producer status was interpreted as a known Slack form")
	}
	data.Request.Status = "pending"
	data.Request.Message = strings.Repeat("x", 3001)
	if got := (&Source{}).ElicitationInvitation(data); strings.Contains(string(got.Blocks), "Fill in here") {
		t.Fatal("truncated form instructions were offered in Slack")
	}
}
