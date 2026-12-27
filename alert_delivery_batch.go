package main

import (
	"fmt"
	"strings"
)

// A sampling cycle is already an aggregation window. It allows a burst of
// metrics from one connection to share quota without waiting for a timer.
// Keep distinct incidents, reminders and recoveries in separate messages.
const maxNoticeBatch = 10

type noticeBatch []alertEvent

func (b noticeBatch) accepts(e *alertEvent) bool {
	if len(b) == 0 {
		return true
	}
	first := b[0]
	return e.owner != nil && first.owner.Source == e.owner.Source &&
		first.Action == e.Action && first.At.Equal(e.At)
}

func (b noticeBatch) message() string {
	if len(b) == 1 {
		return b[0].message()
	}
	var critical int
	for _, e := range b {
		if e.Severity == "critical" {
			critical++
		}
	}
	var out strings.Builder
	fmt.Fprintf(&out, "DataDeck 同一实例合并 %d 条 · 严重 %d · 警告 %d", len(b), critical, len(b)-critical)
	// Use the existing redacted formatter for every row. Free-form source,
	// scope, rule names and raw errors never enter the webhook.
	for _, e := range b {
		out.WriteString("\n\n")
		out.WriteString(e.message())
	}
	return out.String()
}
