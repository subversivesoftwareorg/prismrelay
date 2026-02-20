package main

import (
	"context"
	"log"
	"sync"
	"time"
)

// Batcher groups log entries per user and flushes by size or interval.
type Batcher struct {
	sender        *Sender
	maxSize       int
	flushInterval time.Duration

	mu      sync.Mutex
	batches map[string][]LogEntry
}

func NewBatcher(sender *Sender, cfg *Config) *Batcher {
	return &Batcher{
		sender:        sender,
		maxSize:       cfg.Batching.Size,
		flushInterval: cfg.Batching.FlushInterval,
		batches:       make(map[string][]LogEntry),
	}
}

// Add adds an entry to the user's batch. Flushes immediately if batch reaches max size.
func (b *Batcher) Add(ctx context.Context, username string, entry LogEntry) {
	b.mu.Lock()
	b.batches[username] = append(b.batches[username], entry)
	if len(b.batches[username]) >= b.maxSize {
		entries := b.batches[username]
		delete(b.batches, username)
		b.mu.Unlock()
		b.send(ctx, username, entries)
		return
	}
	b.mu.Unlock()
}

// Run starts the periodic flush loop. Blocks until ctx is cancelled.
func (b *Batcher) Run(ctx context.Context) {
	ticker := time.NewTicker(b.flushInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			b.FlushAll(ctx)
		}
	}
}

// FlushAll flushes all pending batches.
func (b *Batcher) FlushAll(ctx context.Context) {
	b.mu.Lock()
	pending := make(map[string][]LogEntry, len(b.batches))
	for user, entries := range b.batches {
		pending[user] = entries
	}
	// Clear batches optimistically; failed ones get re-added
	b.batches = make(map[string][]LogEntry)
	b.mu.Unlock()

	for user, entries := range pending {
		b.send(ctx, user, entries)
	}
}

func (b *Batcher) send(ctx context.Context, username string, entries []LogEntry) {
	req := LogBatchRequest{
		User:    username,
		Entries: entries,
	}

	if err := b.sender.SendBatch(ctx, req); err != nil {
		log.Printf("Failed to send batch for %s (%d entries): %v", username, len(entries), err)
		// Re-add failed entries for next attempt
		b.mu.Lock()
		b.batches[username] = append(entries, b.batches[username]...)
		b.mu.Unlock()
	}
}
