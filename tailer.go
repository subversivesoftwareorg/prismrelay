package main

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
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

	// files holds the file last read for each user, to notice when the
	// path starts pointing at a different file. Only Run's goroutine
	// touches it.
	files map[string]os.FileInfo
}

func NewTailer(cfg *Config, offsets *OffsetTracker, batcher *Batcher, summarizer *Summarizer) *Tailer {
	return &Tailer{
		logDir:       cfg.Source.LogDir,
		pollInterval: cfg.Source.PollInterval,
		offsets:      offsets,
		batcher:      batcher,
		summarizer:   summarizer,
		files:        make(map[string]os.FileInfo),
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

	// A different file at the same path (rotated by rename, or deleted and
	// recreated) is read from the start, even if it has already grown past
	// the old offset. This only covers files replaced while the relay is
	// running, and a recreated file that reuses the old inode looks the same;
	// the size check below still catches those when the new file is shorter.
	//
	// Both resets are stored straight away. Otherwise, if the new file is
	// still empty, the early return below would keep the old offset, and the
	// next poll would seek into the new file once it grew past that offset.
	if prev, ok := t.files[username]; ok && !os.SameFile(prev, info) {
		log.Printf("File %s was replaced, reading from the start", basename)
		offset = 0
		t.offsets.Set(username, 0)
	}
	t.files[username] = info

	// Handle log rotation: if file is smaller than offset, reset
	if info.Size() < offset {
		log.Printf("File %s appears rotated (size %d < offset %d), resetting", basename, info.Size(), offset)
		offset = 0
		t.offsets.Set(username, 0)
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

	// Track the offset line by line rather than asking the file for its
	// position: the reader buffers ahead, so the file position can be past
	// lines that were never handled.
	reader := bufio.NewReader(f)
	pos := offset
	for ctx.Err() == nil {
		line, n, err := readLine(reader)
		if err != nil {
			// io.EOF here means the file ends partway through a line. The
			// writer may not have finished it, so leave it for the next poll.
			if err != io.EOF {
				log.Printf("Error reading %s: %v", path, err)
			}
			break
		}
		pos += n

		if line == nil {
			log.Printf("Skipping line longer than %d bytes in %s", maxLineSize, basename)
			continue
		}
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

	t.offsets.Set(username, pos)
}

// maxLineSize is the longest log line the tailer will parse. Longer lines are
// skipped.
const maxLineSize = 1024 * 1024

// readLine reads the next newline-terminated line from r. It returns the line
// without its newline and the number of bytes consumed, newline included. A
// line longer than maxLineSize is consumed but returned as nil. If r ends
// before a newline, readLine returns io.EOF and the partial line should be
// treated as unread.
func readLine(r *bufio.Reader) (line []byte, n int64, err error) {
	var buf []byte
	tooLong := false
	for {
		chunk, err := r.ReadSlice('\n')
		n += int64(len(chunk))
		if !tooLong {
			buf = append(buf, chunk...)
			if len(buf) > maxLineSize+1 { // +1 for the newline
				tooLong, buf = true, nil
			}
		}
		if err == bufio.ErrBufferFull {
			continue
		}
		if err != nil {
			return nil, n, err
		}
		if tooLong {
			return nil, n, nil
		}
		return buf[:len(buf)-1], n, nil
	}
}
