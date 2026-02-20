package main

import "time"

// LogEntry matches prism's JSONL log format exactly.
type LogEntry struct {
	Timestamp string            `json:"timestamp"`
	Method    string            `json:"method"`
	Host      string            `json:"host"`
	Path      string            `json:"path,omitempty"`
	UserAgent string            `json:"user_agent,omitempty"`
	Headers   map[string]string `json:"headers,omitempty"`
}

// LogBatchRequest is the payload for POST /api/v1/logs.
type LogBatchRequest struct {
	User    string     `json:"user"`
	Entries []LogEntry `json:"entries"`
}

// LogBatchResponse is the response from POST /api/v1/logs.
type LogBatchResponse struct {
	Accepted int `json:"accepted"`
}

// SummaryRequest is the payload for POST /api/v1/summaries.
type SummaryRequest struct {
	GeneratedAt time.Time              `json:"generated_at"`
	PeriodStart time.Time              `json:"period_start"`
	PeriodEnd   time.Time              `json:"period_end"`
	Users       map[string]UserSummary `json:"users"`
}

// SummaryResponse is the response from POST /api/v1/summaries.
type SummaryResponse struct {
	Accepted bool `json:"accepted"`
}

// UserSummary contains per-user traffic stats for a summary period.
type UserSummary struct {
	TotalRequests    int              `json:"total_requests"`
	HostCounts       map[string]int   `json:"host_counts"`
	MethodCounts     map[string]int   `json:"method_counts"`
	TopDomains       []DomainCount    `json:"top_domains"`
	ActivityTimeline []ActivityBucket `json:"activity_timeline"`
}

// DomainCount is a domain + request count pair for top-N rankings.
type DomainCount struct {
	Domain string `json:"domain"`
	Count  int    `json:"count"`
}

// ActivityBucket is a minute-bucketed request count.
type ActivityBucket struct {
	Minute time.Time `json:"minute"`
	Count  int       `json:"count"`
}
