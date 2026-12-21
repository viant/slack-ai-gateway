package slack

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"math"
	"math/big"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/clipperhouse/uax29/v2/graphemes"
	sdk "github.com/slack-go/slack"
	"github.com/viant/slack-ai-gateway/internal/gateway"
)

const elicitationAction = "elicitation_open"
const elicitationCallback = "elicitation_submit"
const elicitationValueAction = "value"
const safeElicitationInteger = float64(1<<53 - 1)
const elicitationMaxBlocks = 100
const elicitationInputLabelLimit = 2000
const elicitationOptionLabelLimit = 75
const elicitationOptionEllipsis = "[…]"

// This is a Slack presentation profile, not a JSON Schema validator. A schema
// outside this complete profile is presented only in the producer's full form.
type elicitationForm struct {
	title, description string
	fields             []elicitationField
}

type elicitationField struct {
	name, label, hint, kind string
	required                bool
	checkboxList            bool
	order                   float64
	initial                 any
	minLength, maxLength    int
	minimum, maximum        *float64
	minItems, maxItems      int
	options                 []elicitationOption
}

type elicitationOption struct{ value, label string }

func compileElicitationForm(raw json.RawMessage) (*elicitationForm, error) {
	var root map[string]json.RawMessage
	if json.Unmarshal(raw, &root) != nil || !elicitationKeys(root, "type", "properties", "required", "title", "description", "$schema", "additionalProperties") {
		return nil, fmt.Errorf("unsupported form schema")
	}
	var kind string
	if json.Unmarshal(root["type"], &kind) != nil || kind != "object" {
		return nil, fmt.Errorf("form must be an object")
	}
	for _, key := range []string{"title", "description", "$schema"} {
		if v, ok := root[key]; ok {
			var s string
			if json.Unmarshal(v, &s) != nil || utf8.RuneCountInString(s) > 3000 {
				return nil, fmt.Errorf("unsupported form annotation")
			}
		}
	}
	if v, ok := root["additionalProperties"]; ok {
		var b bool
		if json.Unmarshal(v, &b) != nil {
			return nil, fmt.Errorf("unsupported additional properties")
		}
	}
	var required []string
	if v, ok := root["required"]; ok && json.Unmarshal(v, &required) != nil {
		return nil, fmt.Errorf("unsupported required fields")
	}
	wanted := map[string]bool{}
	for _, name := range required {
		if wanted[name] {
			return nil, fmt.Errorf("duplicate required field")
		}
		wanted[name] = true
	}
	// Decode properties in producer order, including original Unicode field names.
	decoder := json.NewDecoder(bytes.NewReader(root["properties"]))
	if token, err := decoder.Token(); err != nil || token != json.Delim('{') {
		return nil, fmt.Errorf("missing properties")
	}
	form, seen := &elicitationForm{}, map[string]bool{}
	_ = json.Unmarshal(root["title"], &form.title)
	_ = json.Unmarshal(root["description"], &form.description)
	for decoder.More() {
		token, err := decoder.Token()
		if err != nil {
			return nil, err
		}
		name, ok := token.(string)
		if !ok || seen[name] {
			return nil, fmt.Errorf("invalid property")
		}
		seen[name] = true
		var property map[string]json.RawMessage
		if decoder.Decode(&property) != nil {
			return nil, fmt.Errorf("invalid property schema")
		}
		field, err := compileElicitationField(name, property, wanted[name])
		if err != nil {
			return nil, err
		}
		form.fields = append(form.fields, field)
	}
	if _, err := decoder.Token(); err != nil {
		return nil, err
	}
	for name := range wanted {
		if !seen[name] {
			return nil, fmt.Errorf("required field has no control")
		}
	}
	// Leave room for introduction, limits and full-form link in the 100-block view.
	if len(form.fields) == 0 || len(form.fields) > 96 {
		return nil, fmt.Errorf("unsupported field count")
	}
	// Agently attaches this order before serializing the schema. Keep the
	// incoming order for fields with equal or absent priorities.
	sort.SliceStable(form.fields, func(i, j int) bool {
		return form.fields[i].order < form.fields[j].order
	})
	return form, nil
}

func compileElicitationField(name string, p map[string]json.RawMessage, required bool) (elicitationField, error) {
	f := elicitationField{name: name, label: name, required: required, maxLength: 3000, maxItems: 100}
	if p == nil {
		return f, fmt.Errorf("unsupported property schema")
	}
	if raw := p["x-ui-order"]; raw != nil && json.Unmarshal(raw, &f.order) != nil {
		return f, fmt.Errorf("unsupported field order")
	}
	if v, ok := p["title"]; ok && json.Unmarshal(v, &f.label) != nil {
		return f, fmt.Errorf("unsupported label")
	}
	if v, ok := p["description"]; ok && json.Unmarshal(v, &f.hint) != nil {
		return f, fmt.Errorf("unsupported description")
	}
	if f.label == "" || utf8.RuneCountInString(f.label) > elicitationInputLabelLimit || utf8.RuneCountInString(f.hint) > 2000 {
		return f, fmt.Errorf("field text exceeds Slack limits")
	}
	if v, ok := p["type"]; ok && json.Unmarshal(v, &f.kind) != nil {
		return f, fmt.Errorf("unsupported property type")
	}
	if f.kind == "" && (p["enum"] != nil || p["oneOf"] != nil || p["anyOf"] != nil) {
		f.kind = "string"
	}
	common := []string{"type", "title", "description", "default", "x-ui-order"}
	keys := append([]string(nil), common...)
	switch f.kind {
	case "string":
		keys = append(keys, "minLength", "maxLength", "format", "enum", "enumNames", "oneOf", "anyOf")
		for key, target := range map[string]*int{"minLength": &f.minLength, "maxLength": &f.maxLength} {
			if v, ok := p[key]; ok {
				n, err := elicitationNonnegativeInt(v)
				if err != nil {
					return f, err
				}
				*target = n
			}
		}
		f.maxLength = min(f.maxLength, 3000)
		if f.maxLength < 1 || f.minLength > f.maxLength {
			return f, fmt.Errorf("unsupported string bounds")
		}
		if v, ok := p["format"]; ok {
			var format string
			if json.Unmarshal(v, &format) != nil || format != "date" || p["minLength"] != nil || p["maxLength"] != nil || p["enum"] != nil || p["oneOf"] != nil || p["anyOf"] != nil {
				return f, fmt.Errorf("unsupported string format")
			}
			f.kind = "date"
		}
		var err error
		f.options, err = elicitationOptions(p)
		if err != nil {
			return f, err
		}
		if len(f.options) > 0 {
			for _, option := range f.options {
				if n := utf8.RuneCountInString(option.value); n < f.minLength || n > f.maxLength {
					return f, fmt.Errorf("choice conflicts with string bounds")
				}
			}
			f.kind = "choice"
		}
	case "boolean":
		f.options = []elicitationOption{{"true", "Yes"}, {"false", "No"}}
	case "number", "integer":
		keys = append(keys, "minimum", "maximum")
		for key, target := range map[string]**float64{"minimum": &f.minimum, "maximum": &f.maximum} {
			if v, ok := p[key]; ok {
				var n float64
				if json.Unmarshal(v, &n) != nil || math.IsNaN(n) || math.IsInf(n, 0) {
					return f, fmt.Errorf("unsupported number bound")
				}
				*target = &n
			}
		}
		if f.kind == "integer" {
			minimum, maximum := -safeElicitationInteger, safeElicitationInteger
			if f.minimum != nil {
				minimum = max(minimum, math.Ceil(*f.minimum))
			}
			if f.maximum != nil {
				maximum = min(maximum, math.Floor(*f.maximum))
			}
			f.minimum, f.maximum = &minimum, &maximum
		}
		if f.minimum != nil && f.maximum != nil && *f.minimum > *f.maximum {
			return f, fmt.Errorf("unsupported number bounds")
		}
	case "array":
		keys = append(keys, "items", "minItems", "maxItems", "uniqueItems", "x-ui-widget")
		var item map[string]json.RawMessage
		if json.Unmarshal(p["items"], &item) != nil || !elicitationKeys(item, "type", "enum", "enumNames", "oneOf", "anyOf") {
			return f, fmt.Errorf("unsupported array items")
		}
		if v, ok := item["type"]; ok {
			var kind string
			if json.Unmarshal(v, &kind) != nil || kind != "string" {
				return f, fmt.Errorf("unsupported array type")
			}
		}
		var err error
		f.options, err = elicitationOptions(item)
		if err != nil || len(f.options) == 0 {
			return f, fmt.Errorf("array requires static string choices")
		}
		f.checkboxList = item["enum"] != nil
		if raw := p["x-ui-widget"]; raw != nil {
			var widget string
			if json.Unmarshal(raw, &widget) != nil || !f.checkboxList || (widget != "tags" && widget != "checkboxGroup") {
				return f, fmt.Errorf("unsupported array widget")
			}
		}
		for key, target := range map[string]*int{"minItems": &f.minItems, "maxItems": &f.maxItems} {
			if v, ok := p[key]; ok {
				n, err := elicitationNonnegativeInt(v)
				if err != nil {
					return f, err
				}
				*target = n
			}
		}
		f.maxItems = min(f.maxItems, len(f.options))
		if f.minItems > 1 || f.maxItems < 1 || f.minItems > f.maxItems {
			return f, fmt.Errorf("unsupported selection bounds")
		}
		if v, ok := p["uniqueItems"]; ok {
			var unique bool
			if json.Unmarshal(v, &unique) != nil {
				return f, fmt.Errorf("unsupported uniqueness")
			}
		}
	default:
		return f, fmt.Errorf("unsupported property type")
	}
	if !elicitationKeys(p, keys...) {
		return f, fmt.Errorf("unsupported field feature")
	}
	if raw, ok := p["default"]; ok {
		decoder := json.NewDecoder(bytes.NewReader(raw))
		decoder.UseNumber()
		if decoder.Decode(&f.initial) != nil || f.initial == nil {
			return f, fmt.Errorf("default cannot be displayed")
		}
		// An empty array from Agently starts the list without a selection.
		// Submission still checks minItems.
		if choices, ok := f.initial.([]any); f.kind == "array" && ok && len(choices) == 0 {
			f.initial = nil
		} else if !f.validInitial(f.initial) {
			return f, fmt.Errorf("default cannot be displayed")
		}
	}
	return f, nil
}

func elicitationKeys(object map[string]json.RawMessage, allowed ...string) bool {
	if object == nil {
		return false
	}
	for key, raw := range object {
		if bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
			return false
		}
		found := false
		for _, candidate := range allowed {
			found = found || candidate == key
		}
		if !found {
			return false
		}
	}
	return true
}

func elicitationNonnegativeInt(raw json.RawMessage) (int, error) {
	var n float64
	if json.Unmarshal(raw, &n) != nil || n < 0 || !elicitationSafeInteger(string(raw)) {
		return 0, fmt.Errorf("unsupported integer constraint")
	}
	return int(n), nil
}

func elicitationSafeInteger(text string) bool {
	number, ok := new(big.Rat).SetString(text)
	if !ok || !number.IsInt() {
		return false
	}
	return new(big.Int).Abs(number.Num()).Cmp(big.NewInt(1<<53-1)) <= 0
}

func elicitationOptions(p map[string]json.RawMessage) ([]elicitationOption, error) {
	var result []elicitationOption
	if raw, ok := p["enum"]; ok {
		if p["oneOf"] != nil || p["anyOf"] != nil {
			return nil, fmt.Errorf("ambiguous choice schema")
		}
		var values, labels []*string
		if json.Unmarshal(raw, &values) != nil {
			return nil, fmt.Errorf("unsupported choices")
		}
		if raw, ok := p["enumNames"]; ok {
			if json.Unmarshal(raw, &labels) != nil || len(labels) != len(values) {
				return nil, fmt.Errorf("unsupported choice labels")
			}
		}
		for i, value := range values {
			if value == nil || labels != nil && labels[i] == nil {
				return nil, fmt.Errorf("unsupported choice value")
			}
			label := *value
			if labels != nil {
				label = *labels[i]
			}
			result = append(result, elicitationOption{*value, label})
		}
	} else if raw := p["oneOf"]; raw != nil || p["anyOf"] != nil {
		if raw != nil && p["anyOf"] != nil || p["enumNames"] != nil {
			return nil, fmt.Errorf("ambiguous named choices")
		}
		if raw == nil {
			raw = p["anyOf"]
		}
		var choices []map[string]json.RawMessage
		if json.Unmarshal(raw, &choices) != nil {
			return nil, fmt.Errorf("unsupported named choices")
		}
		for _, choice := range choices {
			if !elicitationKeys(choice, "const", "title", "type") {
				return nil, fmt.Errorf("unsupported named choice")
			}
			var option elicitationOption
			if json.Unmarshal(choice["const"], &option.value) != nil || json.Unmarshal(choice["title"], &option.label) != nil {
				return nil, fmt.Errorf("unsupported named choice values")
			}
			if raw := choice["type"]; raw != nil {
				var kind string
				if json.Unmarshal(raw, &kind) != nil || kind != "string" {
					return nil, fmt.Errorf("unsupported named choice type")
				}
			}
			result = append(result, option)
		}
	} else if p["enumNames"] != nil {
		return nil, fmt.Errorf("choice labels without choices")
	} else {
		return nil, nil
	}
	if len(result) == 0 || len(result) > 100 {
		return nil, fmt.Errorf("unsupported choice count")
	}
	seen := map[string]bool{}
	labels := map[string]bool{}
	for i := range result {
		option := &result[i]
		if option.label == "" || seen[option.value] {
			return nil, fmt.Errorf("unsupported or duplicate choice")
		}
		seen[option.value] = true

		label := shortenElicitationOptionLabel(option.label)
		shortened := label != option.label
		previouslyShortened, exists := labels[label]
		if shortened && label == elicitationOptionEllipsis || exists && (shortened || previouslyShortened) {
			return nil, fmt.Errorf("choices cannot be distinguished after shortening")
		}
		labels[label] = shortened
		option.label = label
	}
	return result, nil
}

func shortenElicitationOptionLabel(label string) string {
	length := utf8.RuneCountInString(label)
	if length <= elicitationOptionLabelLimit {
		return label
	}
	// Keep both ends, where producers often place a stable identifier.
	const tailLimit = 20
	head := elicitationLabelPrefix(label, elicitationOptionLabelLimit-utf8.RuneCountInString(elicitationOptionEllipsis)-tailLimit)
	skip := length - tailLimit
	clusters := graphemes.FromString(label)
	for clusters.Next() {
		if skip <= 0 {
			return head + elicitationOptionEllipsis + label[clusters.Start():]
		}
		skip -= utf8.RuneCountInString(clusters.Value())
	}
	return head + elicitationOptionEllipsis
}

func elicitationLabelPrefix(label string, limit int) string {
	clusters := graphemes.FromString(label)
	for clusters.Next() {
		limit -= utf8.RuneCountInString(clusters.Value())
		if limit < 0 {
			return label[:clusters.Start()]
		}
	}
	return label
}

func (f elicitationField) option(value string) (int, bool) {
	for i, option := range f.options {
		if option.value == value {
			return i, true
		}
	}
	return 0, false
}

func (f elicitationField) validInitial(value any) bool {
	switch f.kind {
	case "string":
		s, ok := value.(string)
		return ok && utf8.RuneCountInString(s) >= f.minLength && utf8.RuneCountInString(s) <= f.maxLength
	case "date":
		s, ok := value.(string)
		_, err := time.Parse("2006-01-02", s)
		return ok && err == nil
	case "choice":
		s, ok := value.(string)
		_, exists := f.option(s)
		return ok && exists
	case "boolean":
		_, ok := value.(bool)
		return ok
	case "number", "integer":
		number, ok := value.(json.Number)
		if !ok {
			return false
		}
		n, err := number.Float64()
		return err == nil && !math.IsNaN(n) && !math.IsInf(n, 0) && (f.kind != "integer" || elicitationSafeInteger(number.String())) && (f.minimum == nil || n >= *f.minimum) && (f.maximum == nil || n <= *f.maximum)
	case "array":
		values, ok := value.([]any)
		if !ok || len(values) < f.minItems || len(values) > f.maxItems {
			return false
		}
		seen := map[string]bool{}
		for _, value := range values {
			s, ok := value.(string)
			_, exists := f.option(s)
			if !ok || !exists || seen[s] {
				return false
			}
			seen[s] = true
		}
		return true
	}
	return false
}

func elicitationPlain(text string) *sdk.TextBlockObject {
	return sdk.NewTextBlockObject(sdk.PlainTextType, text, false, false)
}

func (f elicitationField) blockID() string {
	return fmt.Sprintf("field_%x", sha256.Sum256([]byte(f.name)))
}

func (f elicitationField) element(initial any) sdk.BlockElement {
	switch f.kind {
	case "string":
		input := sdk.NewPlainTextInputBlockElement(nil, elicitationValueAction)
		input.Multiline, input.MinLength, input.MaxLength = true, f.minLength, f.maxLength
		input.InitialValue, _ = initial.(string)
		return input
	case "date":
		input := sdk.NewDatePickerBlockElement(elicitationValueAction)
		input.InitialDate, _ = initial.(string)
		return input
	case "number", "integer":
		input := sdk.NewNumberInputBlockElement(nil, elicitationValueAction, f.kind != "integer")
		if number, ok := initial.(json.Number); ok {
			n, _ := number.Float64()
			input.InitialValue = strconv.FormatFloat(n, 'f', -1, 64)
		}
		if f.minimum != nil {
			input.MinValue = strconv.FormatFloat(*f.minimum, 'f', -1, 64)
		}
		if f.maximum != nil {
			input.MaxValue = strconv.FormatFloat(*f.maximum, 'f', -1, 64)
		}
		return input
	}
	options := f.optionBlocks()
	if f.kind == "array" {
		input := sdk.NewOptionsMultiSelectBlockElement(sdk.MultiOptTypeStatic, nil, elicitationValueAction, options...)
		input.MaxSelectedItems = &f.maxItems
		if values, ok := initial.([]any); ok {
			for _, value := range values {
				if i, found := f.option(value.(string)); found {
					input.InitialOptions = append(input.InitialOptions, options[i])
				}
			}
		}
		return input
	}
	input := sdk.NewOptionsSelectBlockElement(sdk.OptTypeStatic, nil, elicitationValueAction, options...)
	if initial != nil {
		value, _ := initial.(string)
		if f.kind == "boolean" {
			value = strconv.FormatBool(initial.(bool))
		}
		if i, found := f.option(value); found {
			input.InitialOption = options[i]
		}
	}
	return input
}

func elicitationOptionID(index int) string {
	return "o" + strconv.Itoa(index)
}

func (f elicitationField) optionBlocks() []*sdk.OptionBlockObject {
	options := make([]*sdk.OptionBlockObject, 0, len(f.options))
	for i, option := range f.options {
		options = append(options, sdk.NewOptionBlockObject(elicitationOptionID(i), elicitationPlain(option.label), nil))
	}
	return options
}

func (form *elicitationForm) view(data gateway.ElicitationViewData) (sdk.ModalViewRequest, error) {
	view := elicitationMessageView("Your input", "")
	view.CallbackID, view.Submit = elicitationCallback, elicitationPlain("Continue")
	meta, _ := json.Marshal(elicitationViewMetadata{Reference: data.Reference, SchemaHash: data.SchemaHash})
	view.PrivateMetadata = string(meta)
	var response map[string]any
	if len(data.Response) > 0 {
		decoder := json.NewDecoder(bytes.NewReader(data.Response))
		decoder.UseNumber()
		if decoder.Decode(&response) != nil || response == nil {
			return view, fmt.Errorf("saved response cannot be presented")
		}
	}
	if data.State == "failed" {
		notice := elicitationPlain("Your response was not accepted. Review the values and try again, or use the full form.")
		view.Blocks.BlockSet = append(view.Blocks.BlockSet, sdk.NewSectionBlock(notice, nil, nil))
	}
	for _, message := range []string{data.Request.Message, form.title, form.description} {
		if message != "" {
			if utf8.RuneCountInString(message) > 3000 {
				return view, fmt.Errorf("form instructions exceed Slack limits")
			}
			view.Blocks.BlockSet = append(view.Blocks.BlockSet, sdk.NewSectionBlock(elicitationPlain(message), nil, nil))
		}
	}
	view.Blocks.BlockSet = append(view.Blocks.BlockSet, sdk.NewSectionBlock(elicitationPlain("Slack supports text up to 3000 characters, up to 100 choices, and whole numbers from −9007199254740991 to 9007199254740991. Use the full form for other values."), nil, nil))
	budget := elicitationMaxBlocks - len(view.Blocks.BlockSet)
	if data.URL != "" {
		budget--
	}
	if data.State != "failed" {
		budget-- // Reserve the notice if the producer rejects the answer.
	}
	if form.fitsCheckboxes(budget) {
		view.CallbackID = elicitationCheckboxCallback
	}
	for _, field := range form.fields {
		initial := field.initial
		if response != nil {
			initial = response[field.name]
		}
		if initial != nil && !field.validInitial(initial) {
			return view, fmt.Errorf("saved field cannot be presented")
		}
		if view.CallbackID == elicitationCheckboxCallback && field.checkboxList {
			view.Blocks.BlockSet = append(view.Blocks.BlockSet, field.checkboxInputs(initial)...)
			continue
		}
		var hint *sdk.TextBlockObject
		if field.hint != "" {
			hint = elicitationPlain(field.hint)
		}
		optional := !field.required || field.kind == "string" && field.minLength == 0 || field.kind == "array" && field.minItems == 0
		input := sdk.NewInputBlock(field.blockID(), elicitationPlain(field.label), hint, field.element(initial)).WithOptional(optional)
		view.Blocks.BlockSet = append(view.Blocks.BlockSet, input)
	}
	if data.URL != "" {
		view.Blocks.BlockSet = append(view.Blocks.BlockSet, elicitationFullFormAction(data.URL))
	}
	if len(view.Blocks.BlockSet) > elicitationMaxBlocks {
		return view, fmt.Errorf("form exceeds Slack block limit")
	}
	return view, nil
}

func (form *elicitationForm) decode(values map[string]map[string]sdk.BlockAction, checkboxes bool) (json.RawMessage, map[string]string) {
	response, fieldErrors := map[string]any{}, map[string]string{}
	for _, field := range form.fields {
		block := field.blockID()
		action := values[block][elicitationValueAction]
		var value any
		var empty, invalid bool
		switch field.kind {
		case "string":
			value, empty = action.Value, action.Value == ""
			invalid = utf8.RuneCountInString(action.Value) < field.minLength || utf8.RuneCountInString(action.Value) > field.maxLength
		case "number", "integer":
			empty = action.Value == ""
			if !empty {
				n, err := strconv.ParseFloat(action.Value, 64)
				invalid = err != nil || math.IsNaN(n) || math.IsInf(n, 0) || field.kind == "integer" && !elicitationSafeInteger(action.Value) || field.minimum != nil && n < *field.minimum || field.maximum != nil && n > *field.maximum
				value = n // Core's native payload contract uses float64.
			}
		case "date":
			empty, value = action.SelectedDate == "", action.SelectedDate
			_, err := time.Parse("2006-01-02", action.SelectedDate)
			invalid = err != nil
		case "boolean", "choice":
			empty = action.SelectedOption.Value == ""
			if !empty {
				invalid = true
				for j, option := range field.options {
					if action.SelectedOption.Value == elicitationOptionID(j) {
						value, invalid = option.value, false
						if field.kind == "boolean" {
							value = option.value == "true"
						}
					}
				}
			}
		case "array":
			selection, valid := field.arraySelection(values, block, checkboxes && field.checkboxList)
			value, empty = selection, valid && len(selection) == 0
			invalid = !valid || len(selection) < field.minItems || len(selection) > field.maxItems
		}
		if empty && !field.required {
			continue
		}
		allowsEmpty := field.kind == "string" && field.minLength == 0 || field.kind == "array" && field.minItems == 0
		if invalid || empty && !allowsEmpty {
			fieldErrors[block] = "Check this value, or use the full form."
			continue
		}
		response[field.name] = value
	}
	if len(fieldErrors) > 0 {
		return nil, fieldErrors
	}
	raw, err := json.Marshal(response)
	if err != nil {
		return nil, map[string]string{form.fields[0].blockID(): "These values cannot be submitted. Use the full form."}
	}
	return raw, nil
}

// arraySelection validates the option ID against its owning block and resolves
// it to the producer's exact value, independently of the displayed label.
func (f elicitationField) arraySelection(values map[string]map[string]sdk.BlockAction, block string, checkboxes bool) ([]string, bool) {
	groupSize := len(f.options)
	if checkboxes {
		groupSize = elicitationCheckboxOptionsPerGroup
	}
	var selected []int
	seen := make([]bool, len(f.options))
	for start := 0; start < len(f.options); start += groupSize {
		end := min(start+groupSize, len(f.options))
		action := values[elicitationCheckboxBlockID(block, start/groupSize)][elicitationValueAction]
		for _, option := range action.SelectedOptions {
			index, err := strconv.Atoi(strings.TrimPrefix(option.Value, "o"))
			if err != nil || index < start || index >= end || option.Value != elicitationOptionID(index) || seen[index] {
				return nil, false
			}
			seen[index] = true
			selected = append(selected, index)
		}
	}
	if checkboxes {
		sort.Ints(selected) // Combine the groups in schema order.
	}
	result := make([]string, len(selected))
	for i, index := range selected {
		result[i] = f.options[index].value
	}
	return result, true
}
