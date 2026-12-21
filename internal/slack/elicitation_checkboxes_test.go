package slack

import (
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"unicode/utf8"

	sdk "github.com/slack-go/slack"
	"github.com/viant/slack-ai-gateway/internal/gateway"
)

func segmentOptionNames(count int) []string {
	options := make([]string, count)
	for i := range options {
		options[i] = fmt.Sprintf("Segment %02d | V:%d", i+1, 10100+i)
	}
	return options
}

func segmentElicitationProperty(options []string) map[string]any {
	return map[string]any{
		"type": "array", "title": "Choose segments", "description": "Choose from the ranked segments.",
		"items":    map[string]any{"type": "string", "enum": options},
		"minItems": 1, "uniqueItems": true, "default": []string{}, "x-ui-widget": "tags",
	}
}

func elicitationPropertiesTestData(t *testing.T, properties map[string]any, required ...string) gateway.ElicitationViewData {
	t.Helper()
	schema, err := json.Marshal(map[string]any{"type": "object", "properties": properties, "required": required})
	if err != nil {
		t.Fatal(err)
	}
	return elicitationTestData(string(schema))
}

func checkboxTestInputs(view sdk.ModalViewRequest) []*sdk.InputBlock {
	var result []*sdk.InputBlock
	for _, block := range view.Blocks.BlockSet {
		if input, ok := block.(*sdk.InputBlock); ok {
			if _, ok := input.Element.(*sdk.CheckboxGroupsBlockElement); ok {
				result = append(result, input)
			}
		}
	}
	return result
}

func checkboxTestSelections(inputs []*sdk.InputBlock, positions map[int][]int) map[string]map[string]sdk.BlockAction {
	values := map[string]map[string]sdk.BlockAction{}
	for group, indexes := range positions {
		input := inputs[group]
		choices := input.Element.(*sdk.CheckboxGroupsBlockElement).Options
		action := sdk.BlockAction{}
		for _, index := range indexes {
			action.SelectedOptions = append(action.SelectedOptions, *choices[index])
		}
		values[input.BlockID] = map[string]sdk.BlockAction{elicitationValueAction: action}
	}
	return values
}

func TestElicitationCheckboxGroupSizes(t *testing.T) {
	for _, test := range []struct {
		count  int
		widget string
		sizes  []int
	}{
		{10, "", []int{10}},
		{11, "checkboxGroup", []int{10, 1}},
		{20, "tags", []int{10, 10}},
		{37, "tags", []int{10, 10, 10, 7}},
	} {
		t.Run(fmt.Sprint(test.count), func(t *testing.T) {
			options := segmentOptionNames(test.count)
			field := segmentElicitationProperty(options)
			if test.widget == "" {
				delete(field, "x-ui-widget")
			} else {
				field["x-ui-widget"] = test.widget
			}
			data := elicitationPropertiesTestData(t, map[string]any{"selections": field}, "selections")
			source := &Source{}
			part := source.ElicitationInvitation(data)
			if !strings.Contains(part.Blocks, "Fill in here") || !strings.Contains(part.Blocks, "Open full form") {
				t.Fatal("expected both paths to the form")
			}
			view, err := source.renderElicitationForm(data)
			if err != nil || view.CallbackID != elicitationCheckboxCallback {
				t.Fatalf("default checkbox modal could not be displayed: %v", err)
			}
			groupIDs := map[string]bool{}
			var sizes []int
			var shown []string
			for i, input := range checkboxTestInputs(view) {
				control := input.Element.(*sdk.CheckboxGroupsBlockElement)
				if !input.Optional || groupIDs[input.BlockID] || len(control.InitialOptions) != 0 || (i > 0 && input.Hint != nil) {
					t.Fatalf("unexpected field setup in group %d: %+v", i+1, input)
				}
				groupIDs[input.BlockID] = true
				sizes = append(sizes, len(control.Options))
				for _, option := range control.Options {
					shown = append(shown, option.Text.Text)
				}
			}
			if !reflect.DeepEqual(sizes, test.sizes) || !reflect.DeepEqual(shown, options) {
				t.Fatalf("group sizes %v or option order differ from the original schema", sizes)
			}
		})
	}
}

func TestElicitationCheckboxSelectionAndRestore(t *testing.T) {
	options := segmentOptionNames(37)
	property := segmentElicitationProperty(options)
	property["default"] = []string{options[0], options[36]}
	property["maxItems"] = 2
	data := elicitationPropertiesTestData(t, map[string]any{"selections": property}, "selections")
	form, err := compileElicitationForm(data.Request.Schema)
	if err != nil {
		t.Fatal(err)
	}
	view, err := form.view(data)
	if err != nil {
		t.Fatal(err)
	}
	inputs := checkboxTestInputs(view)
	if len(inputs) != 4 {
		t.Fatalf("expected four groups, got %d", len(inputs))
	}
	for group, want := range map[int]string{0: "o0", 3: "o36"} {
		got := inputs[group].Element.(*sdk.CheckboxGroupsBlockElement).InitialOptions
		if len(got) != 1 || got[0].Value != want {
			t.Fatalf("group %d lost its saved default: %v", group+1, got)
		}
	}

	for _, test := range []struct {
		name      string
		positions map[int][]int
		want      []string
	}{
		{"required_empty", nil, nil},
		{"only_last_group", map[int][]int{3: {6}}, []string{options[36]}},
		{"several_groups", map[int][]int{0: {1}, 3: {6}}, []string{options[1], options[36]}},
		{"too_many_across_groups", map[int][]int{0: {0, 1}, 3: {6}}, nil},
	} {
		t.Run(test.name, func(t *testing.T) {
			raw, errors := form.decode(checkboxTestSelections(inputs, test.positions), true)
			if test.want == nil {
				if raw != nil || errors[inputs[0].BlockID] == "" {
					t.Fatalf("invalid combined selection was accepted: %s %v", raw, errors)
				}
				return
			}
			var response map[string][]string
			if len(errors) != 0 || json.Unmarshal(raw, &response) != nil || !reflect.DeepEqual(response["selections"], test.want) {
				t.Fatalf("unexpected combined selection: %s %v", raw, errors)
			}
		})
	}

	outsideGroup := map[string]map[string]sdk.BlockAction{
		inputs[0].BlockID: {elicitationValueAction: {SelectedOptions: []sdk.OptionBlockObject{{Value: "o36"}}}},
	}
	if _, errors := form.decode(outsideGroup, true); errors[inputs[0].BlockID] == "" {
		t.Fatal("an option ID was accepted in the wrong group")
	}

	data.State = "failed"
	data.Response, _ = json.Marshal(map[string][]string{"selections": {options[13], options[36]}})
	restored, err := form.view(data)
	if err != nil {
		t.Fatal(err)
	}
	inputs = checkboxTestInputs(restored)
	if len(inputs) != 4 {
		t.Fatalf("rejected form lost its groups: %d", len(inputs))
	}
	for group, input := range inputs {
		want := map[int]string{1: "o13", 3: "o36"}[group]
		got := input.Element.(*sdk.CheckboxGroupsBlockElement).InitialOptions
		if want == "" && len(got) != 0 || want != "" && (len(got) != 1 || got[0].Value != want) {
			t.Fatalf("group %d restored the wrong values: %v", group+1, got)
		}
	}
}

func TestElicitationUsesDropdownWhenCheckboxesExceedModalBudget(t *testing.T) {
	fields := map[string]any{"selections": segmentElicitationProperty(segmentOptionNames(37))}
	for i := 0; i < 95; i++ {
		fields[fmt.Sprintf("text_%02d", i)] = map[string]any{"type": "string"}
	}
	data := elicitationPropertiesTestData(t, fields, "selections")
	source := &Source{}
	view, err := source.renderElicitationForm(data)
	if err != nil || view.CallbackID != elicitationCallback || len(checkboxTestInputs(view)) != 0 {
		t.Fatalf("expected compact layout of a form near the block limit: %v", err)
	}
	element, ok := elicitationInputs(view)["Choose segments"].Element.(*sdk.MultiSelectBlockElement)
	if !ok || len(element.Options) != 37 {
		t.Fatal("fallback dropdown lost supported choices")
	}
}

func TestElicitationShortensDisplayedChoicesInBothLayouts(t *testing.T) {
	tail := " | V:123456789012345"
	longValue := strings.Repeat("ż", 58) + tail
	limitValue := strings.Repeat("ą", 75)
	options := []string{longValue, limitValue}
	data := elicitationPropertiesTestData(t, map[string]any{
		"city":       map[string]any{"type": "string", "enum": options},
		"selections": segmentElicitationProperty(options),
		"namedChoices": map[string]any{"type": "array", "items": map[string]any{
			"oneOf": []map[string]string{{"const": longValue, "title": longValue}, {"const": limitValue, "title": limitValue}},
		}},
	}, "city", "selections", "namedChoices")
	form, err := compileElicitationForm(data.Request.Schema)
	if err != nil {
		t.Fatal(err)
	}

	view, err := form.view(data)
	if err != nil {
		t.Fatal(err)
	}
	inputs := elicitationInputs(view)
	single := inputs["city"].Element.(*sdk.SelectBlockElement).Options
	multi := inputs["Choose segments"].Element.(*sdk.CheckboxGroupsBlockElement).Options
	dropdown := inputs["namedChoices"].Element.(*sdk.MultiSelectBlockElement).Options
	wantLabel := strings.Repeat("ż", 52) + "[…]" + tail
	for _, shown := range [][]*sdk.OptionBlockObject{single, multi, dropdown} {
		if shown[0].Text.Text != wantLabel || utf8.RuneCountInString(shown[0].Text.Text) > 75 || shown[1].Text.Text != limitValue {
			t.Fatalf("display did not shorten only the overlong label: %v", shown)
		}
	}

	state := elicitationStateFor(form, map[string]sdk.BlockAction{
		"city":         {SelectedOption: *single[0]},
		"selections":   {SelectedOptions: []sdk.OptionBlockObject{*multi[0]}},
		"namedChoices": {SelectedOptions: []sdk.OptionBlockObject{*dropdown[0]}},
	})
	raw, errors := form.decode(state, view.CallbackID == elicitationCheckboxCallback)
	want, _ := json.Marshal(map[string]any{"city": longValue, "selections": []string{longValue}, "namedChoices": []string{longValue}})
	if len(errors) > 0 || string(raw) != string(want) {
		t.Fatalf("shortened label changed the submitted value: %s %v", raw, errors)
	}
}

func TestElicitationShorteningKeepsGraphemes(t *testing.T) {
	head := strings.Repeat("a", 51)
	tail := strings.Repeat("b", 19)
	label := head + "e\u0301" + strings.Repeat("x", 30) + "o\u0301" + tail
	if got, want := shortenElicitationOptionLabel(label), head+"[…]"+tail; got != want {
		t.Fatalf("shortening split a grapheme: %q", got)
	}
}

func TestElicitationLabelCollisionOffersOnlyOpenFullForm(t *testing.T) {
	head, tail := strings.Repeat("a", 52), strings.Repeat("b", 20)
	long := head + "middle text" + tail
	short := head + "[…]" + tail
	for _, choices := range [][]string{{long, short}, {short, long}, {long, head + "another middle" + tail}} {
		data := elicitationPropertiesTestData(t, map[string]any{"selections": segmentElicitationProperty(choices)}, "selections")
		part := (&Source{}).ElicitationInvitation(data)
		if strings.Contains(part.Blocks, "Fill in here") || !strings.Contains(part.Blocks, "Open full form") {
			t.Fatal("indistinguishable options were offered in Slack")
		}
	}
}
