package main

import (
	_ "embed"
	"encoding/json"
	"maps"
	"slices"
)

type engineCapability struct {
	Name     string   `json:"name"`
	Features []string `json:"features"`
}

// Only engine-level eligibility is shared with the browser. A connection
// still needs its own environment, identity, grant and write checks.
//
//go:embed web/src/engineCapabilities.json
var capabilityJSON []byte

var engineCapabilities = func() map[string]engineCapability {
	var features map[string]engineCapability
	if err := json.Unmarshal(capabilityJSON, &features); err != nil {
		panic(err)
	}
	return features
}()

func engineKinds() []string {
	return slices.Sorted(maps.Keys(engineCapabilities))
}

func engineSupports(kind, feature string) bool {
	return slices.Contains(engineCapabilities[kind].Features, feature)
}

func (s *source) supportsDB(feature string) bool {
	return s != nil && s.db != nil && engineSupports(s.Info.Kind, feature)
}
