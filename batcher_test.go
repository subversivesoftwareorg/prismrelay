package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"testing"
	"time"
)

// fakeAPI is a loopback stand-in for the relay API that records the log
// batches it receives. Tests never contact a real endpoint.
type fakeAPI struct {
	server   *httptest.Server
	received chan LogBatchRequest

	mu       sync.Mutex
	batches  []LogBatchRequest
	failNext int // number of upcoming requests to answer with 503
}

func newFakeAPI(t *testing.T) *fakeAPI {
	t.Helper()
	f := &fakeAPI{received: make(chan LogBatchRequest, 100)}
	f.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/logs" {
			t.Errorf("unexpected request to %s", r.URL.Path)
			http.NotFound(w, r)
			return
		}
		var req LogBatchRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Errorf("decoding batch: %v", err)
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}

		f.mu.Lock()
		if f.failNext > 0 {
			f.failNext--
			f.mu.Unlock()
			http.Error(w, "unavailable", http.StatusServiceUnavailable)
			return
		}
		f.batches = append(f.batches, req)
		f.mu.Unlock()

		select {
		case f.received <- req:
		default:
		}
		json.NewEncoder(w).Encode(LogBatchResponse{Accepted: len(req.Entries)})
	}))
	t.Cleanup(f.server.Close)
	return f
}

func (f *fakeAPI) failRequests(n int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failNext = n
}

func (f *fakeAPI) recorded() []LogBatchRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.batches)
}

func newTestBatcher(api *fakeAPI, size int, flushInterval time.Duration) *Batcher {
	cfg := &Config{
		// One attempt per send keeps failure tests fast: no retry backoff.
		API:      APIConfig{Endpoint: api.server.URL, Timeout: 5 * time.Second, MaxRetries: 1},
		Batching: BatchConfig{Size: size, FlushInterval: flushInterval},
	}
	return NewBatcher(NewSender(cfg), cfg)
}

// testEntry returns a log entry identified by its host.
func testEntry(host string) LogEntry {
	return LogEntry{Timestamp: "2026-01-02T03:04:05Z", Method: "GET", Host: host, Path: "/"}
}

func hosts(entries []LogEntry) []string {
	out := make([]string, len(entries))
	for i, e := range entries {
		out[i] = e.Host
	}
	return out
}

func pendingHosts(b *Batcher, user string) []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return hosts(b.batches[user])
}

// batchesByUser indexes received batches by user. It fails the test if a
// user received more than one batch.
func batchesByUser(t *testing.T, batches []LogBatchRequest) map[string][]string {
	t.Helper()
	out := make(map[string][]string)
	for _, b := range batches {
		if _, dup := out[b.User]; dup {
			t.Errorf("user %q received more than one batch", b.User)
		}
		out[b.User] = hosts(b.Entries)
	}
	return out
}

func TestBatcherDoesNotSendBelowSize(t *testing.T) {
	api := newFakeAPI(t)
	b := newTestBatcher(api, 3, time.Hour)
	ctx := context.Background()

	b.Add(ctx, "alice", testEntry("a1"))
	b.Add(ctx, "alice", testEntry("a2"))

	if got := api.recorded(); len(got) != 0 {
		t.Fatalf("sent %d batches before reaching the size limit", len(got))
	}
	if got, want := pendingHosts(b, "alice"), []string{"a1", "a2"}; !slices.Equal(got, want) {
		t.Errorf("pending = %v, want %v", got, want)
	}
}

func TestBatcherSendsWhenSizeReached(t *testing.T) {
	api := newFakeAPI(t)
	b := newTestBatcher(api, 3, time.Hour)
	ctx := context.Background()

	for _, h := range []string{"a1", "a2", "a3"} {
		b.Add(ctx, "alice", testEntry(h))
	}

	got := api.recorded()
	if len(got) != 1 {
		t.Fatalf("sent %d batches, want 1", len(got))
	}
	if got[0].User != "alice" {
		t.Errorf("batch user = %q, want alice", got[0].User)
	}
	if h, want := hosts(got[0].Entries), []string{"a1", "a2", "a3"}; !slices.Equal(h, want) {
		t.Errorf("batch entries = %v, want %v (in order)", h, want)
	}
	if p := pendingHosts(b, "alice"); len(p) != 0 {
		t.Errorf("entries still pending after a successful send: %v", p)
	}
}

func TestBatcherSizeTriggerRepeats(t *testing.T) {
	api := newFakeAPI(t)
	b := newTestBatcher(api, 2, time.Hour)
	ctx := context.Background()

	for i := 1; i <= 5; i++ {
		b.Add(ctx, "alice", testEntry(fmt.Sprintf("a%d", i)))
	}

	got := api.recorded()
	if len(got) != 2 {
		t.Fatalf("sent %d batches, want 2", len(got))
	}
	if h, want := hosts(got[0].Entries), []string{"a1", "a2"}; !slices.Equal(h, want) {
		t.Errorf("first batch = %v, want %v", h, want)
	}
	if h, want := hosts(got[1].Entries), []string{"a3", "a4"}; !slices.Equal(h, want) {
		t.Errorf("second batch = %v, want %v", h, want)
	}
	if p, want := pendingHosts(b, "alice"), []string{"a5"}; !slices.Equal(p, want) {
		t.Errorf("pending = %v, want %v", p, want)
	}
}

func TestBatcherSizeIsCountedPerUser(t *testing.T) {
	api := newFakeAPI(t)
	b := newTestBatcher(api, 2, time.Hour)
	ctx := context.Background()

	b.Add(ctx, "alice", testEntry("a1"))
	b.Add(ctx, "bob", testEntry("b1"))
	if got := api.recorded(); len(got) != 0 {
		t.Fatalf("entries from different users were counted together: sent %d batches", len(got))
	}

	b.Add(ctx, "alice", testEntry("a2"))
	got := api.recorded()
	if len(got) != 1 || got[0].User != "alice" {
		t.Fatalf("got batches %+v, want a single batch for alice", got)
	}
	if p, want := pendingHosts(b, "bob"), []string{"b1"}; !slices.Equal(p, want) {
		t.Errorf("bob pending = %v, want %v", p, want)
	}
}

func TestBatcherFlushAllSendsPartialBatches(t *testing.T) {
	api := newFakeAPI(t)
	b := newTestBatcher(api, 100, time.Hour)
	ctx := context.Background()

	b.Add(ctx, "alice", testEntry("a1"))
	b.Add(ctx, "alice", testEntry("a2"))
	b.Add(ctx, "bob", testEntry("b1"))
	b.FlushAll(ctx)

	got := batchesByUser(t, api.recorded())
	want := map[string][]string{"alice": {"a1", "a2"}, "bob": {"b1"}}
	if len(got) != len(want) {
		t.Fatalf("flushed batches = %v, want %v", got, want)
	}
	for user, w := range want {
		if !slices.Equal(got[user], w) {
			t.Errorf("%s batch = %v, want %v", user, got[user], w)
		}
	}

	// Everything was delivered, so a second flush sends nothing.
	b.FlushAll(ctx)
	if n := len(api.recorded()); n != 2 {
		t.Errorf("second FlushAll sent %d more batch(es), want 0", n-2)
	}
}

func TestBatcherFlushAllWithNothingPending(t *testing.T) {
	api := newFakeAPI(t)
	b := newTestBatcher(api, 100, time.Hour)

	b.FlushAll(context.Background())

	if got := api.recorded(); len(got) != 0 {
		t.Errorf("FlushAll with nothing pending sent %d batches", len(got))
	}
}

func TestBatcherKeepsFailedFlushForNextAttempt(t *testing.T) {
	api := newFakeAPI(t)
	b := newTestBatcher(api, 100, time.Hour)
	ctx := context.Background()

	b.Add(ctx, "alice", testEntry("a1"))
	b.Add(ctx, "alice", testEntry("a2"))

	api.failRequests(1)
	b.FlushAll(ctx)
	if got := api.recorded(); len(got) != 0 {
		t.Fatalf("fake API recorded %d batches during a failed flush", len(got))
	}
	if p, want := pendingHosts(b, "alice"), []string{"a1", "a2"}; !slices.Equal(p, want) {
		t.Fatalf("after failed flush, pending = %v, want %v", p, want)
	}

	// New entries queue behind the ones that failed.
	b.Add(ctx, "alice", testEntry("a3"))
	b.FlushAll(ctx)

	got := api.recorded()
	if len(got) != 1 {
		t.Fatalf("sent %d batches after recovery, want 1", len(got))
	}
	if h, want := hosts(got[0].Entries), []string{"a1", "a2", "a3"}; !slices.Equal(h, want) {
		t.Errorf("retried batch = %v, want %v (failed entries first, in order)", h, want)
	}
	if p := pendingHosts(b, "alice"); len(p) != 0 {
		t.Errorf("entries still pending after recovery: %v", p)
	}
}

func TestBatcherKeepsFailedSizeTriggeredSend(t *testing.T) {
	api := newFakeAPI(t)
	b := newTestBatcher(api, 2, time.Hour)
	ctx := context.Background()

	api.failRequests(1)
	b.Add(ctx, "alice", testEntry("a1"))
	b.Add(ctx, "alice", testEntry("a2")) // triggers a send, which fails

	if p, want := pendingHosts(b, "alice"), []string{"a1", "a2"}; !slices.Equal(p, want) {
		t.Fatalf("after failed send, pending = %v, want %v", p, want)
	}

	b.FlushAll(ctx)
	got := api.recorded()
	if len(got) != 1 {
		t.Fatalf("sent %d batches after recovery, want 1", len(got))
	}
	if h, want := hosts(got[0].Entries), []string{"a1", "a2"}; !slices.Equal(h, want) {
		t.Errorf("retried batch = %v, want %v", h, want)
	}
}

func TestBatcherRunFlushesOnInterval(t *testing.T) {
	api := newFakeAPI(t)
	b := newTestBatcher(api, 100, 10*time.Millisecond)
	ctx, cancel := context.WithCancel(context.Background())

	done := make(chan struct{})
	go func() {
		b.Run(ctx)
		close(done)
	}()

	b.Add(ctx, "alice", testEntry("a1"))

	select {
	case req := <-api.received:
		if req.User != "alice" || !slices.Equal(hosts(req.Entries), []string{"a1"}) {
			t.Errorf("interval flush sent %+v, want alice:[a1]", req)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("partial batch was not flushed on the interval")
	}

	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return after the context was cancelled")
	}
}
