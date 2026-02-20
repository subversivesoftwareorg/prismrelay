package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"time"
)

// Sender sends batches and summaries to the API with retries and backoff.
type Sender struct {
	client     *http.Client
	endpoint   string
	apiKey     string
	maxRetries int
}

func NewSender(cfg *Config) *Sender {
	return &Sender{
		client: &http.Client{
			Timeout: cfg.API.Timeout,
		},
		endpoint:   cfg.API.Endpoint,
		apiKey:     cfg.API.Key,
		maxRetries: cfg.API.MaxRetries,
	}
}

// SendBatch sends a log batch to POST /api/v1/logs.
func (s *Sender) SendBatch(ctx context.Context, batch LogBatchRequest) error {
	var resp LogBatchResponse
	return s.doWithRetry(ctx, "/api/v1/logs", batch, &resp)
}

// SendSummary sends a summary to POST /api/v1/summaries.
func (s *Sender) SendSummary(ctx context.Context, summary SummaryRequest) error {
	var resp SummaryResponse
	return s.doWithRetry(ctx, "/api/v1/summaries", summary, &resp)
}

func (s *Sender) doWithRetry(ctx context.Context, path string, payload any, result any) error {
	body, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("marshaling request: %w", err)
	}

	url := s.endpoint + path
	var lastErr error

	for attempt := range s.maxRetries {
		if err := ctx.Err(); err != nil {
			return err
		}

		lastErr = s.doRequest(ctx, url, body, result)
		if lastErr == nil {
			return nil
		}

		// Don't retry on client errors (4xx)
		if isClientError(lastErr) {
			return lastErr
		}

		// Exponential backoff with jitter
		if attempt < s.maxRetries-1 {
			backoff := s.backoffDuration(attempt)
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(backoff):
			}
		}
	}

	return fmt.Errorf("after %d retries: %w", s.maxRetries, lastErr)
}

func (s *Sender) doRequest(ctx context.Context, url string, body []byte, result any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("creating request: %w", err)
	}

	req.Header.Set("Content-Type", "application/json")
	if s.apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+s.apiKey)
	}

	resp, err := s.client.Do(req)
	if err != nil {
		return fmt.Errorf("sending request: %w", err)
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return fmt.Errorf("reading response: %w", err)
	}

	if resp.StatusCode >= 400 {
		return &apiError{
			StatusCode: resp.StatusCode,
			Body:       string(respBody),
		}
	}

	if result != nil && len(respBody) > 0 {
		if err := json.Unmarshal(respBody, result); err != nil {
			return fmt.Errorf("parsing response: %w", err)
		}
	}

	return nil
}

// backoffDuration returns base * 2^attempt capped at 30s, plus 10% jitter.
func (s *Sender) backoffDuration(attempt int) time.Duration {
	base := time.Second
	backoff := base << uint(attempt) // base * 2^attempt
	if backoff > 30*time.Second {
		backoff = 30 * time.Second
	}
	// Add 10% jitter
	jitter := time.Duration(rand.Int64N(int64(backoff) / 10))
	return backoff + jitter
}

type apiError struct {
	StatusCode int
	Body       string
}

func (e *apiError) Error() string {
	return fmt.Sprintf("API error %d: %s", e.StatusCode, e.Body)
}

func isClientError(err error) bool {
	if ae, ok := err.(*apiError); ok {
		return ae.StatusCode >= 400 && ae.StatusCode < 500
	}
	return false
}
