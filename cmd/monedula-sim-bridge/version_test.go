package main

import "testing"

func TestBuildVersionPrefersTheStampedVersion(t *testing.T) {
	old := version
	t.Cleanup(func() { version = old })
	version = "1.0.0"
	if got := buildVersion(); got != "1.0.0" {
		t.Fatalf("buildVersion() = %q, want 1.0.0", got)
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
