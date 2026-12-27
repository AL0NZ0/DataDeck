package main

import "testing"

func TestMonitoringAdapters(t *testing.T) {
	if len(engineMonitoring) != len(engineCapabilities) {
		t.Fatal("monitoring adapter count differs from engine catalog")
	}
	for _, kind := range engineKinds() {
		adapter := engineMonitoring[kind]
		if adapter.sample == nil || adapter.inspect == nil {
			t.Errorf("%s: incomplete monitoring adapter", kind)
		}
	}
}
