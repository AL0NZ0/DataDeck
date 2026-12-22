package main

import "time"

// Background modes skip session and lock details. Alerts also skip digests.
type sampleMode uint8

const (
	sampleInteractive sampleMode = iota
	sampleHistory
	sampleSummary
	sampleProbe
)

// Only the current sample includes diagnostics. Trend points retain numbers
// alone. Counters stay on the server to avoid loss of precision in JS.
type liveSnapshot struct {
	mode     sampleMode
	At       time.Time          `json:"at"`
	Values   map[string]float64 `json:"values"`
	Counters map[string]uint64  `json:"-"`
	Epoch    string             `json:"-"`
	Uptime   uint64             `json:"-"`
	Sessions []liveSession      `json:"sessions"`
	Locks    []liveLock         `json:"locks"`
	Slow     []liveStatement    `json:"slow"`
	Issues   map[string]string  `json:"issues"`
}

type liveSession struct {
	ID      string  `json:"id"`
	State   string  `json:"state"`
	Wait    string  `json:"wait"`
	Seconds float64 `json:"seconds"`
	SQL     string  `json:"sql"`
}

type liveLock struct {
	Waiting  string  `json:"waiting"`
	Blocking string  `json:"blocking"`
	Seconds  float64 `json:"seconds"`
	Resource string  `json:"resource"`
}

type liveStatement struct {
	key     string  // Database digest, never returned to the client.
	SQL     string  `json:"sql"`
	Calls   uint64  `json:"calls"`
	AvgMs   float64 `json:"avgMs"`
	MaxMs   float64 `json:"maxMs"`
	TotalMs float64 `json:"totalMs"`
}

func newLiveSnapshot() liveSnapshot {
	return liveSnapshot{At: time.Now(), Values: make(map[string]float64), Counters: make(map[string]uint64), Issues: make(map[string]string),
		Sessions: []liveSession{}, Locks: []liveLock{}, Slow: []liveStatement{}}
}
