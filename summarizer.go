package main

import (
	"context"
	"log"
	"net"
	"sort"
	"sync"
	"time"
)

// Summarizer accumulates per-user stats and periodically generates summaries.
type Summarizer struct {
	sender   *Sender
	interval time.Duration
	topN     int

	mu          sync.Mutex
	periodStart time.Time
	users       map[string]*userAccumulator
}

type userAccumulator struct {
	totalRequests int
	hostCounts    map[string]int
	methodCounts  map[string]int
	minuteCounts  map[time.Time]int
}

func newUserAccumulator() *userAccumulator {
	return &userAccumulator{
		hostCounts:   make(map[string]int),
		methodCounts: make(map[string]int),
		minuteCounts: make(map[time.Time]int),
	}
}

func NewSummarizer(sender *Sender, cfg *Config) *Summarizer {
	return &Summarizer{
		sender:      sender,
		interval:    cfg.Summary.Interval,
		topN:        cfg.Summary.TopN,
		periodStart: time.Now().UTC().Truncate(cfg.Summary.Interval),
		users:       make(map[string]*userAccumulator),
	}
}

// Add records a log entry into the current period's accumulators.
func (s *Summarizer) Add(username string, entry LogEntry) {
	s.mu.Lock()
	defer s.mu.Unlock()

	acc, ok := s.users[username]
	if !ok {
		acc = newUserAccumulator()
		s.users[username] = acc
	}

	acc.totalRequests++
	acc.hostCounts[entry.Host]++
	acc.methodCounts[entry.Method]++

	// Bucket by minute
	ts, err := time.Parse(time.RFC3339, entry.Timestamp)
	if err == nil {
		minute := ts.Truncate(time.Minute)
		acc.minuteCounts[minute]++
	}
}

// Run starts the periodic summary loop. Blocks until ctx is cancelled.
func (s *Summarizer) Run(ctx context.Context) {
	ticker := time.NewTicker(s.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.generateAndSend(ctx)
		}
	}
}

func (s *Summarizer) generateAndSend(ctx context.Context) {
	s.mu.Lock()
	now := time.Now().UTC()
	periodStart := s.periodStart
	users := s.users

	// Reset for next period
	s.periodStart = now.Truncate(s.interval)
	s.users = make(map[string]*userAccumulator)
	s.mu.Unlock()

	if len(users) == 0 {
		return
	}

	req := SummaryRequest{
		GeneratedAt: now,
		PeriodStart: periodStart,
		PeriodEnd:   now,
		Users:       make(map[string]UserSummary, len(users)),
	}

	for username, acc := range users {
		req.Users[username] = s.buildUserSummary(acc)
	}

	if err := s.sender.SendSummary(ctx, req); err != nil {
		log.Printf("Failed to send summary: %v", err)
		// Merge accumulators back so next period includes this data
		s.mu.Lock()
		for username, acc := range users {
			existing, ok := s.users[username]
			if !ok {
				s.users[username] = acc
				continue
			}
			mergeAccumulator(existing, acc)
		}
		s.mu.Unlock()
	}
}

func (s *Summarizer) buildUserSummary(acc *userAccumulator) UserSummary {
	summary := UserSummary{
		TotalRequests: acc.totalRequests,
		HostCounts:    acc.hostCounts,
		MethodCounts:  acc.methodCounts,
		TopDomains:    s.computeTopDomains(acc.hostCounts),
	}

	// Build sorted activity timeline
	timeline := make([]ActivityBucket, 0, len(acc.minuteCounts))
	for minute, count := range acc.minuteCounts {
		timeline = append(timeline, ActivityBucket{Minute: minute, Count: count})
	}
	sort.Slice(timeline, func(i, j int) bool {
		return timeline[i].Minute.Before(timeline[j].Minute)
	})
	summary.ActivityTimeline = timeline

	return summary
}

func (s *Summarizer) computeTopDomains(hostCounts map[string]int) []DomainCount {
	// Aggregate by domain (strip port)
	domainCounts := make(map[string]int)
	for host, count := range hostCounts {
		domain := host
		if h, _, err := net.SplitHostPort(host); err == nil {
			domain = h
		}
		domainCounts[domain] += count
	}

	// Sort by count descending
	ranked := make([]DomainCount, 0, len(domainCounts))
	for domain, count := range domainCounts {
		ranked = append(ranked, DomainCount{Domain: domain, Count: count})
	}
	sort.Slice(ranked, func(i, j int) bool {
		return ranked[i].Count > ranked[j].Count
	})

	if len(ranked) > s.topN {
		ranked = ranked[:s.topN]
	}

	return ranked
}

func mergeAccumulator(dst, src *userAccumulator) {
	dst.totalRequests += src.totalRequests
	for k, v := range src.hostCounts {
		dst.hostCounts[k] += v
	}
	for k, v := range src.methodCounts {
		dst.methodCounts[k] += v
	}
	for k, v := range src.minuteCounts {
		dst.minuteCounts[k] += v
	}
}
