package slack

import (
	"fmt"
	"strconv"
	"unicode/utf8"

	sdk "github.com/slack-go/slack"
)

const elicitationCheckboxCallback = "elicitation_submit_checkboxes"
const elicitationCheckboxOptionsPerGroup = 10

func (form *elicitationForm) fitsCheckboxes(blockBudget int) bool {
	count := len(form.fields)
	hasCheckboxes := false
	for _, field := range form.fields {
		if field.checkboxList {
			hasCheckboxes = true
			count += (len(field.options) - 1) / elicitationCheckboxOptionsPerGroup
		}
	}
	return hasCheckboxes && count <= blockBudget
}

func elicitationCheckboxBlockID(fieldBlock string, group int) string {
	if group == 0 {
		return fieldBlock
	}
	return fieldBlock + "_" + strconv.Itoa(group+1)
}

func (f elicitationField) checkboxInputs(initial any) []sdk.Block {
	selected := map[string]bool{}
	if values, ok := initial.([]any); ok {
		for _, value := range values {
			selected[value.(string)] = true
		}
	}

	options := f.optionBlocks()
	groupCount := (len(options) + elicitationCheckboxOptionsPerGroup - 1) / elicitationCheckboxOptionsPerGroup
	inputs := make([]sdk.Block, 0, groupCount)
	block := f.blockID()
	for start := 0; start < len(options); start += elicitationCheckboxOptionsPerGroup {
		group := start / elicitationCheckboxOptionsPerGroup
		end := min(start+elicitationCheckboxOptionsPerGroup, len(options))
		control := sdk.NewCheckboxGroupsBlockElement(elicitationValueAction, options[start:end]...)
		for i := start; i < end; i++ {
			if selected[f.options[i].value] {
				control.InitialOptions = append(control.InitialOptions, options[i])
			}
		}

		label := f.label
		if groupCount > 1 {
			suffix := fmt.Sprintf(" (%d/%d)", group+1, groupCount)
			label = elicitationLabelPrefix(label, elicitationInputLabelLimit-len(suffix)) + suffix
		}
		var hint *sdk.TextBlockObject
		if group == 0 {
			message := f.hint
			if f.required && f.minItems > 0 {
				const requirement = "Select at least one option."
				if message == "" {
					message = requirement
				} else if utf8.RuneCountInString(message)+len(requirement)+1 <= 2000 {
					message = requirement + " " + message
				}
			}
			if message != "" {
				hint = elicitationPlain(message)
			}
		}
		// All groups belong to one field. Continue validates their combined selection.
		input := sdk.NewInputBlock(elicitationCheckboxBlockID(block, group), elicitationPlain(label), hint, control)
		inputs = append(inputs, input.WithOptional(true))
	}
	return inputs
}
