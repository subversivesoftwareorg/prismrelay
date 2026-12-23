package main

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

// tailerHarness wires a Tailer to real components with a batch size large
// enough that nothing is sent, so tests can inspect what was dispatched.
type tailerHarness struct {
	t          *testing.T
	logDir     string
	tailer     *Tailer
	batcher    *Batcher
	summarizer *Summarizer
	offsets    *OffsetTracker
}

func newTailerHarness(t *testing.T) *tailerHarness {
	t.Helper()
	return newTailerHarnessAt(t, t.TempDir(), t.TempDir())
}

func newTailerHarnessAt(t *testing.T, logDir, stateDir string) *tailerHarness {
	t.Helper()
	api := newFakeAPI(t)
	cfg := &Config{
		Source:   SourceConfig{LogDir: logDir, PollInterval: time.Hour},
		API:      APIConfig{Endpoint: api.server.URL, Timeout: 5 * time.Second, MaxRetries: 1},
		Batching: BatchConfig{Size: 1 << 20, FlushInterval: time.Hour},
		Summary:  SummaryConfig{Interval: time.Hour, TopN: 10},
	}
	offsets, err := NewOffsetTracker(stateDir)
	if err != nil {
		t.Fatalf("NewOffsetTracker: %v", err)
	}
	sender := NewSender(cfg)
	batcher := NewBatcher(sender, cfg)
	summarizer := NewSummarizer(sender, cfg)
	t.Cleanup(func() {
		if got := api.recorded(); len(got) != 0 {
			t.Errorf("tailer test unexpectedly sent %d batches", len(got))
		}
	})
	return &tailerHarness{
		t:          t,
		logDir:     logDir,
		tailer:     NewTailer(cfg, offsets, batcher, summarizer),
		batcher:    batcher,
		summarizer: summarizer,
		offsets:    offsets,
	}
}

func (h *tailerHarness) poll() { h.tailer.poll(context.Background()) }

func (h *tailerHarness) path(user string) string {
	return filepath.Join(h.logDir, user+".jsonl")
}

// expect checks the hosts dispatched so far for user and the stored offset.
func (h *tailerHarness) expect(user string, wantHosts []string, wantOffset int64) {
	h.t.Helper()
	if got := pendingHosts(h.batcher, user); !slices.Equal(got, wantHosts) {
		h.t.Errorf("dispatched for %s = %v, want %v", user, got, wantHosts)
	}
	if got := h.offsets.Get(user); got != wantOffset {
		h.t.Errorf("offset for %s = %d, want %d", user, got, wantOffset)
	}
}

// logLine returns a prism log line for host, including the trailing newline.
func logLine(t *testing.T, host string) string {
	t.Helper()
	data, err := json.Marshal(testEntry(host))
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	return string(data) + "\n"
}

func logLines(t *testing.T, hosts ...string) string {
	t.Helper()
	var s string
	for _, h := range hosts {
		s += logLine(t, h)
	}
	return s
}

// writeFile replaces the contents of path in place (same inode if it exists).
func writeFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), 0644); err != nil {
		t.Fatal(err)
	}
}

func appendFile(t *testing.T, path, content string) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err := f.WriteString(content); err != nil {
		t.Fatal(err)
	}
}

func size(s string) int64 { return int64(len(s)) }

func TestTailerReadsNewLinesAndTracksOffset(t *testing.T) {
	h := newTailerHarness(t)
	first := logLines(t, "a1.example", "a2.example")
	writeFile(t, h.path("alice"), first)

	h.poll()
	h.expect("alice", []string{"a1.example", "a2.example"}, size(first))

	more := logLine(t, "a3.example")
	appendFile(t, h.path("alice"), more)

	h.poll()
	h.expect("alice", []string{"a1.example", "a2.example", "a3.example"}, size(first+more))

	// Entries also reach the summarizer.
	h.summarizer.mu.Lock()
	acc := h.summarizer.users["alice"]
	h.summarizer.mu.Unlock()
	if acc == nil || acc.totalRequests != 3 {
		t.Errorf("summarizer saw %+v, want 3 requests for alice", acc)
	}
}

func TestTailerDoesNotRereadUnchangedFile(t *testing.T) {
	h := newTailerHarness(t)
	content := logLines(t, "a1.example")
	writeFile(t, h.path("alice"), content)

	h.poll()
	h.poll()
	h.poll()

	h.expect("alice", []string{"a1.example"}, size(content))
}

func TestTailerRoutesEntriesByFileName(t *testing.T) {
	h := newTailerHarness(t)
	alice := logLines(t, "a1.example")
	bob := logLines(t, "b1.example", "b2.example")
	writeFile(t, h.path("alice"), alice)
	writeFile(t, h.path("bob"), bob)
	// Files that do not end in .jsonl are ignored.
	writeFile(t, filepath.Join(h.logDir, "notes.txt"), logLines(t, "ignored.example"))
	writeFile(t, h.path("alice")+".1", logLines(t, "rotated.example"))

	h.poll()

	h.expect("alice", []string{"a1.example"}, size(alice))
	h.expect("bob", []string{"b1.example", "b2.example"}, size(bob))
	h.batcher.mu.Lock()
	users := len(h.batcher.batches)
	h.batcher.mu.Unlock()
	if users != 2 {
		t.Errorf("dispatched entries for %d users, want 2", users)
	}
}

func TestTailerSkipsBlankAndMalformedLines(t *testing.T) {
	h := newTailerHarness(t)
	content := logLine(t, "a1.example") +
		"\n" +
		"this is not json\n" +
		`{"timestamp": "truncated` + "\n" +
		logLine(t, "a2.example")
	writeFile(t, h.path("alice"), content)

	h.poll()

	h.expect("alice", []string{"a1.example", "a2.example"}, size(content))
}

func TestTailerResumesFromSavedOffset(t *testing.T) {
	logDir, stateDir := t.TempDir(), t.TempDir()
	before := logLines(t, "a1.example", "a2.example")
	writeFile(t, filepath.Join(logDir, "alice.jsonl"), before)

	h := newTailerHarnessAt(t, logDir, stateDir)
	h.poll()
	h.expect("alice", []string{"a1.example", "a2.example"}, size(before))
	if err := h.offsets.Save(); err != nil {
		t.Fatalf("Save: %v", err)
	}

	// Lines written while the relay is stopped are picked up on restart,
	// and lines already relayed are not sent again.
	after := logLines(t, "a3.example")
	appendFile(t, filepath.Join(logDir, "alice.jsonl"), after)

	restarted := newTailerHarnessAt(t, logDir, stateDir)
	restarted.poll()
	restarted.expect("alice", []string{"a3.example"}, size(before+after))
}

func TestTailerRereadsTruncatedFile(t *testing.T) {
	h := newTailerHarness(t)
	original := logLines(t, "a1.example", "a2.example", "a3.example")
	writeFile(t, h.path("alice"), original)
	h.poll()

	// Truncate in place (as copytruncate does) and write less than before.
	replacement := logLines(t, "b1.example")
	writeFile(t, h.path("alice"), replacement)
	h.poll()

	h.expect("alice", []string{"a1.example", "a2.example", "a3.example", "b1.example"}, size(replacement))
}

func TestTailerRereadsRotatedFileThatIsSmaller(t *testing.T) {
	h := newTailerHarness(t)
	original := logLines(t, "a1.example", "a2.example", "a3.example")
	writeFile(t, h.path("alice"), original)
	h.poll()

	// Rotate by rename and start a new, shorter file.
	if err := os.Rename(h.path("alice"), h.path("alice")+".1"); err != nil {
		t.Fatal(err)
	}
	replacement := logLines(t, "b1.example")
	writeFile(t, h.path("alice"), replacement)
	h.poll()

	h.expect("alice", []string{"a1.example", "a2.example", "a3.example", "b1.example"}, size(replacement))
}

func TestTailerWaitsForPartialLineToComplete(t *testing.T) {
	h := newTailerHarness(t)
	complete := logLine(t, "a1.example")
	partial := logLine(t, "a2.example")
	cut := len(partial) / 2

	// Poll while the writer is halfway through the second line.
	writeFile(t, h.path("alice"), complete+partial[:cut])
	h.poll()
	h.expect("alice", []string{"a1.example"}, size(complete))

	// Once the line is finished it is dispatched whole.
	appendFile(t, h.path("alice"), partial[cut:])
	h.poll()
	h.expect("alice", []string{"a1.example", "a2.example"}, size(complete+partial))
}

func TestTailerCancelledPollDoesNotSkipLines(t *testing.T) {
	h := newTailerHarness(t)
	content := logLines(t, "a1.example", "a2.example", "a3.example")
	writeFile(t, h.path("alice"), content)

	// Shutdown cancels the context while the tailer may still be reading.
	// Lines it did not get to must not count as read.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	h.tailer.tailFile(ctx, h.path("alice"))
	if got := h.offsets.Get("alice"); got != 0 {
		t.Fatalf("offset after a cancelled read = %d, want 0 (no lines were dispatched)", got)
	}

	h.poll()
	h.expect("alice", []string{"a1.example", "a2.example", "a3.example"}, size(content))
}

func TestTailerSkipsOverlongLine(t *testing.T) {
	h := newTailerHarness(t)
	long := testEntry("long.example")
	long.Path = "/" + strings.Repeat("x", maxLineSize)
	data, err := json.Marshal(long)
	if err != nil {
		t.Fatal(err)
	}
	content := logLine(t, "a1.example") + string(data) + "\n" + logLine(t, "a2.example")
	writeFile(t, h.path("alice"), content)

	// The oversized line is dropped, and it must not stop the lines after it.
	h.poll()
	h.expect("alice", []string{"a1.example", "a2.example"}, size(content))
}

func TestTailerRereadsRotatedFileThatIsLarger(t *testing.T) {
	h := newTailerHarness(t)
	original := logLines(t, "a1.example", "a2.example")
	writeFile(t, h.path("alice"), original)
	h.poll()

	// Rotate by rename. Before the next poll, the new file has already
	// grown past the old offset, so its size alone does not reveal the
	// rotation.
	if err := os.Rename(h.path("alice"), h.path("alice")+".1"); err != nil {
		t.Fatal(err)
	}
	replacement := logLines(t, "b1.example", "b2-longer-host.example", "b3.example", "b4-even-longer-host.example")
	if size(replacement) <= size(original) {
		t.Fatal("test setup: replacement must be larger than the original")
	}
	writeFile(t, h.path("alice"), replacement)
	h.poll()

	h.expect("alice", []string{
		"a1.example", "a2.example",
		"b1.example", "b2-longer-host.example", "b3.example", "b4-even-longer-host.example",
	}, size(replacement))
}

func TestTailerKeepsResetAfterRotationToEmptyFile(t *testing.T) {
	h := newTailerHarness(t)
	original := logLines(t, "a1.example", "a2.example")
	writeFile(t, h.path("alice"), original)
	h.poll()

	// The poll runs right after rotation, while the new file is still empty.
	if err := os.Rename(h.path("alice"), h.path("alice")+".1"); err != nil {
		t.Fatal(err)
	}
	writeFile(t, h.path("alice"), "")
	h.poll()

	// By the next poll the new file has grown past the old offset.
	replacement := logLines(t, "b1.example", "b2-longer-host.example", "b3.example")
	appendFile(t, h.path("alice"), replacement)
	h.poll()

	h.expect("alice", []string{
		"a1.example", "a2.example",
		"b1.example", "b2-longer-host.example", "b3.example",
	}, size(replacement))
}

func TestTailerKeepsResetAfterTruncationToEmptyFile(t *testing.T) {
	h := newTailerHarness(t)
	original := logLines(t, "a1.example", "a2.example")
	writeFile(t, h.path("alice"), original)
	h.poll()

	// Truncated in place (as copytruncate does) and polled while empty.
	writeFile(t, h.path("alice"), "")
	h.poll()

	replacement := logLines(t, "b1.example", "b2-longer-host.example", "b3.example")
	appendFile(t, h.path("alice"), replacement)
	h.poll()

	h.expect("alice", []string{
		"a1.example", "a2.example",
		"b1.example", "b2-longer-host.example", "b3.example",
	}, size(replacement))
}
