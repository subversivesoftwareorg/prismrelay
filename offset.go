package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
)

// OffsetTracker tracks byte offsets per user log file and persists them to disk.
type OffsetTracker struct {
	path    string
	mu      sync.Mutex
	offsets map[string]int64
	dirty   bool
}

func NewOffsetTracker(stateDir string) (*OffsetTracker, error) {
	if err := os.MkdirAll(stateDir, 0755); err != nil {
		return nil, fmt.Errorf("creating state directory: %w", err)
	}

	ot := &OffsetTracker{
		path:    filepath.Join(stateDir, "offsets.json"),
		offsets: make(map[string]int64),
	}

	if err := ot.Load(); err != nil {
		return nil, err
	}

	return ot, nil
}

// Load reads offsets from disk. Missing file is not an error (start from 0).
func (ot *OffsetTracker) Load() error {
	ot.mu.Lock()
	defer ot.mu.Unlock()

	data, err := os.ReadFile(ot.path)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("reading offsets file: %w", err)
	}

	if err := json.Unmarshal(data, &ot.offsets); err != nil {
		return fmt.Errorf("parsing offsets file: %w", err)
	}

	return nil
}

// Save persists offsets to disk via atomic write (temp file + rename).
// Only writes if dirty.
func (ot *OffsetTracker) Save() error {
	ot.mu.Lock()
	defer ot.mu.Unlock()

	if !ot.dirty {
		return nil
	}

	data, err := json.Marshal(ot.offsets)
	if err != nil {
		return fmt.Errorf("marshaling offsets: %w", err)
	}

	tmp := ot.path + ".tmp"
	if err := os.WriteFile(tmp, data, 0644); err != nil {
		return fmt.Errorf("writing temp offsets file: %w", err)
	}

	if err := os.Rename(tmp, ot.path); err != nil {
		return fmt.Errorf("renaming offsets file: %w", err)
	}

	ot.dirty = false
	return nil
}

// Get returns the stored byte offset for a user. Returns 0 if not tracked.
func (ot *OffsetTracker) Get(username string) int64 {
	ot.mu.Lock()
	defer ot.mu.Unlock()
	return ot.offsets[username]
}

// Set updates the byte offset for a user.
func (ot *OffsetTracker) Set(username string, offset int64) {
	ot.mu.Lock()
	defer ot.mu.Unlock()
	if ot.offsets[username] != offset {
		ot.offsets[username] = offset
		ot.dirty = true
	}
}
