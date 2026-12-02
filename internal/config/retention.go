package config

import (
	"fmt"
	"math"
	"time"

	"github.com/viant/slack-ai-gateway/internal/gateway"
	"gopkg.in/yaml.v3"
)

// RetentionSettings belongs to one logical integration. Omission disables new
// cleanup; a present block requires an explicit enabled value.
type RetentionSettings struct {
	Enabled            *bool  `yaml:"enabled"`
	ContentDays        *int64 `yaml:"content_days"`
	InactiveThreadDays *int64 `yaml:"inactive_thread_days"`
	IntervalSec        *int64 `yaml:"interval_sec"`
	BatchSize          *int64 `yaml:"batch_size"`
	BatchPauseMS       *int64 `yaml:"batch_pause_ms"`
	MaxRunSec          *int64 `yaml:"max_run_sec"`
}

// RetentionPolicy validates and compiles durations before storage is opened.
// Name scopes current and historical database assignments of this integration.
func (i Integration) RetentionPolicy() (gateway.RetentionPolicy, error) {
	p := gateway.DefaultRetentionPolicy(i.Name)
	s := i.Retention
	if s == nil {
		return p, nil
	}
	if s.Enabled == nil {
		return p, fmt.Errorf("retention.enabled is required")
	}
	p.Enabled = *s.Enabled
	for _, field := range []struct {
		name  string
		value *int64
		unit  time.Duration
		out   *time.Duration
		zero  bool
	}{
		{"content_days", s.ContentDays, 24 * time.Hour, &p.ContentRetention, false},
		{"inactive_thread_days", s.InactiveThreadDays, 24 * time.Hour, &p.InactiveRetention, false},
		{"interval_sec", s.IntervalSec, time.Second, &p.Interval, false},
		{"batch_pause_ms", s.BatchPauseMS, time.Millisecond, &p.BatchPause, true},
		{"max_run_sec", s.MaxRunSec, time.Second, &p.MaxRun, false},
	} {
		if field.value == nil {
			continue
		}
		n := *field.value
		if n < 0 || n == 0 && !field.zero || n > math.MaxInt64/int64(field.unit) {
			constraint := "positive"
			if field.zero {
				constraint = "nonnegative"
			}
			return p, fmt.Errorf("retention.%s must be %s and fit in a time.Duration", field.name, constraint)
		}
		*field.out = time.Duration(n) * field.unit
	}
	if s.BatchSize != nil {
		if *s.BatchSize <= 0 || uint64(*s.BatchSize) > uint64(math.MaxInt) {
			return p, fmt.Errorf("retention.batch_size must be positive and fit in an int")
		}
		p.BatchSize = int(*s.BatchSize)
	}
	return p, nil
}

func validateRetentionMapping(node *yaml.Node) error {
	if node.Kind != yaml.MappingNode {
		return fmt.Errorf("retention must be a mapping with explicit enabled")
	}
	for j := 0; j+1 < len(node.Content); j += 2 {
		name, value := node.Content[j].Value, node.Content[j+1]
		switch name {
		case "enabled":
			if value.Tag != "!!bool" {
				return fmt.Errorf("retention.enabled must be a boolean")
			}
		case "content_days", "inactive_thread_days", "interval_sec", "batch_size", "batch_pause_ms", "max_run_sec":
			if value.Tag != "!!int" {
				return fmt.Errorf("retention.%s must be an integer", name)
			}
		}
	}
	return nil
}
