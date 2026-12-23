package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

func TestOffsetTrackerStartsEmpty(t *testing.T) {
	stateDir := filepath.Join(t.TempDir(), "nested", "state")

	ot, err := NewOffsetTracker(stateDir)
	if err != nil {
		t.Fatalf("NewOffsetTracker: %v", err)
	}
	if info, err := os.Stat(stateDir); err != nil || !info.IsDir() {
		t.Errorf("state directory was not created: %v", err)
	}
	if got := ot.Get("alice"); got != 0 {
		t.Errorf("Get(alice) = %d, want 0 for an untracked user", got)
	}
}

func TestOffsetTrackerSaveAndReload(t *testing.T) {
	stateDir := t.TempDir()
	ot, err := NewOffsetTracker(stateDir)
	if err != nil {
		t.Fatal(err)
	}
	ot.Set("alice", 1234)
	ot.Set("bob", 56)
	if err := ot.Save(); err != nil {
		t.Fatalf("Save: %v", err)
	}

	data, err := os.ReadFile(filepath.Join(stateDir, "offsets.json"))
	if err != nil {
		t.Fatalf("reading saved state: %v", err)
	}
	var onDisk map[string]int64
	if err := json.Unmarshal(data, &onDisk); err != nil {
		t.Fatalf("saved state is not JSON: %v (%q)", err, data)
	}
	if onDisk["alice"] != 1234 || onDisk["bob"] != 56 {
		t.Errorf("saved state = %v", onDisk)
	}
	if _, err := os.Stat(filepath.Join(stateDir, "offsets.json.tmp")); !os.IsNotExist(err) {
		t.Errorf("temporary file left behind after Save (stat err: %v)", err)
	}

	reloaded, err := NewOffsetTracker(stateDir)
	if err != nil {
		t.Fatalf("reloading: %v", err)
	}
	if got := reloaded.Get("alice"); got != 1234 {
		t.Errorf("reloaded Get(alice) = %d, want 1234", got)
	}
	if got := reloaded.Get("bob"); got != 56 {
		t.Errorf("reloaded Get(bob) = %d, want 56", got)
	}
}

func TestOffsetTrackerSavesOnlyWhenChanged(t *testing.T) {
	stateDir := t.TempDir()
	statePath := filepath.Join(stateDir, "offsets.json")
	ot, err := NewOffsetTracker(stateDir)
	if err != nil {
		t.Fatal(err)
	}

	if err := ot.Save(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(statePath); !os.IsNotExist(err) {
		t.Fatalf("Save with no changes wrote a state file (stat err: %v)", err)
	}

	ot.Set("alice", 10)
	if err := ot.Save(); err != nil {
		t.Fatal(err)
	}

	// Replace the file behind the tracker's back. If the next Save writes,
	// it will overwrite this marker.
	const marker = `{"marker":1}`
	if err := os.WriteFile(statePath, []byte(marker), 0644); err != nil {
		t.Fatal(err)
	}
	ot.Set("alice", 10) // unchanged value
	if err := ot.Save(); err != nil {
		t.Fatal(err)
	}
	if data, _ := os.ReadFile(statePath); string(data) != marker {
		t.Errorf("Save rewrote the state file although nothing changed: %s", data)
	}
}

func TestOffsetTrackerRejectsCorruptState(t *testing.T) {
	stateDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(stateDir, "offsets.json"), []byte("not json"), 0644); err != nil {
		t.Fatal(err)
	}

	if _, err := NewOffsetTracker(stateDir); err == nil {
		t.Error("NewOffsetTracker accepted a corrupt state file")
	}
}
