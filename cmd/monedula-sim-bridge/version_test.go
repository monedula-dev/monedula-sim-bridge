package main

import "testing"

func TestBuildVersionPrefersTheStampedVersion(t *testing.T) {
	old := version
	t.Cleanup(func() { version = old })
	version = "0.10.0"
	if got := buildVersion(); got != "0.10.0" {
		t.Fatalf("buildVersion() = %q, want 0.10.0", got)
	}
}

func TestBuildVersionUnstampedTestBinaryIsDev(t *testing.T) {
	old := version
	t.Cleanup(func() { version = old })
	version = "dev"
	// A test binary has no module version ("(devel)"), so the fallback stays dev.
	if got := buildVersion(); got != "dev" {
		t.Fatalf("buildVersion() = %q, want dev", got)
	}
}
