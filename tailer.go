package main

import (
	"bufio"
	"context"
	"encoding/json"
	"log"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// Tailer polls the log directory for JSONL files and dispatches new entries.
type Tailer struct {
	logDir       string
	pollInterval time.Duration
	offsets      *OffsetTracker
	batcher      *Batcher
	summarizer   *Summarizer
}

func NewTailer(cfg *Config, offsets *OffsetTracker, batcher *Batcher, summarizer *Summarizer) *Tailer {
	return &Tailer{
		logDir:       cfg.Source.LogDir,
		pollInterval: cfg.Source.PollInterval,
		offsets:      offsets,
		batcher:      batcher,
		summarizer:   summarizer,
	}
}

// Run starts the polling loop. Blocks until ctx is cancelled.
func (t *Tailer) Run(ctx context.Context) {
	// Do an initial poll immediately
	t.poll(ctx)

	ticker := time.NewTicker(t.pollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			t.poll(ctx)
		}
	}
}

func (t *Tailer) poll(ctx context.Context) {
	matches, err := filepath.Glob(filepath.Join(t.logDir, "*.jsonl"))
	if err != nil {
		log.Printf("Error globbing log files: %v", err)
		return
	}

	for _, path := range matches {
		if ctx.Err() != nil {
			return
		}
		t.tailFile(ctx, path)
	}
}

func (t *Tailer) tailFile(ctx context.Context, path string) {
	basename := filepath.Base(path)
	username := strings.TrimSuffix(basename, ".jsonl")

	info, err := os.Stat(path)
	if err != nil {
		log.Printf("Error stat %s: %v", path, err)
		return
	}

	offset := t.offsets.Get(username)

	// Handle log rotation: if file is smaller than offset, reset
	if info.Size() < offset {
		log.Printf("File %s appears rotated (size %d < offset %d), resetting", basename, info.Size(), offset)
		offset = 0
	}

	// Nothing new to read
	if info.Size() == offset {
		return
	}

	f, err := os.Open(path)
	if err != nil {
		log.Printf("Error opening %s: %v", path, err)
		return
	}
	defer f.Close()

	if offset > 0 {
		if _, err := f.Seek(offset, 0); err != nil {
			log.Printf("Error seeking %s to %d: %v", path, offset, err)
			return
		}
	}

	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 0, 1024*1024), 1024*1024) // 1MB max line

	for scanner.Scan() {
		if ctx.Err() != nil {
			break
		}

		line := scanner.Bytes()
		if len(line) == 0 {
			continue
		}

		var entry LogEntry
		if err := json.Unmarshal(line, &entry); err != nil {
			log.Printf("Error parsing log line in %s: %v", basename, err)
			continue
		}

		t.batcher.Add(ctx, username, entry)
		t.summarizer.Add(username, entry)
	}

	if err := scanner.Err(); err != nil {
		log.Printf("Error reading %s: %v", path, err)
	}

	// Update offset to current position (end of last complete line)
	newOffset, err := f.Seek(0, 1) // current position
	if err != nil {
		log.Printf("Error getting position in %s: %v", path, err)
		return
	}

	t.offsets.Set(username, newOffset)
}
