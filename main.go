package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"
)

const usage = `Prismrelay - Async log relay for Prism proxy

Usage:
  prismrelay [options]

Options:
  -config string    Path to config file (if not set, uses environment variables)

Configuration:
  Prismrelay can be configured via config file OR environment variables.
  If -config is provided, the config file is used. Otherwise, env vars are used.

Environment Variables:
  PRISMRELAY_API_ENDPOINT     API base URL (required)
  PRISMRELAY_API_KEY          Bearer token for API auth
  PRISMRELAY_LOG_DIR          Prism's log directory (default "/data/logs")
  PRISMRELAY_POLL_INTERVAL    How often to check for new log data (default "2s")
  PRISMRELAY_BATCH_SIZE       Max entries per API batch (default 100)
  PRISMRELAY_FLUSH_INTERVAL   Max time before flushing a partial batch (default "5s")
  PRISMRELAY_SUMMARY_INTERVAL How often to generate summaries (default "5m")
  PRISMRELAY_SUMMARY_TOP_N    Number of top domains in summaries (default 10)
  PRISMRELAY_STATE_DIR        Directory for offset persistence (default "/data/state")
  PRISMRELAY_API_TIMEOUT      HTTP client timeout (default "10s")
  PRISMRELAY_MAX_RETRIES      Retry count on transient failures (default 3)
`

func main() {
	if len(os.Args) > 1 {
		switch os.Args[1] {
		case "help", "-help", "--help", "-h":
			fmt.Print(usage)
			return
		}
	}

	configPath := flag.String("config", "", "Path to config file")
	flag.Usage = func() { fmt.Print(usage) }
	flag.Parse()

	var cfg *Config
	var err error

	if *configPath != "" {
		cfg, err = LoadConfig(*configPath)
		if err != nil {
			log.Fatalf("Error loading config file: %v", err)
		}
		log.Printf("Loaded config from %s", *configPath)
	} else if HasEnvConfig() {
		cfg, err = LoadConfigFromEnv()
		if err != nil {
			log.Fatalf("Error loading config from environment: %v", err)
		}
		log.Println("Loaded config from environment variables")
	} else {
		fmt.Fprintln(os.Stderr, "Error: No configuration provided.")
		fmt.Fprintln(os.Stderr, "Use -config to specify a config file, or set PRISMRELAY_API_ENDPOINT environment variable.")
		fmt.Fprintln(os.Stderr, "Run 'prismrelay help' for usage information.")
		os.Exit(1)
	}

	// Create components
	offsets, err := NewOffsetTracker(cfg.State.Directory)
	if err != nil {
		log.Fatalf("Error creating offset tracker: %v", err)
	}

	sender := NewSender(cfg)
	batcher := NewBatcher(sender, cfg)
	summarizer := NewSummarizer(sender, cfg)
	tailer := NewTailer(cfg, offsets, batcher, summarizer)

	// Context for graceful shutdown
	ctx, cancel := context.WithCancel(context.Background())

	// Start goroutines
	go tailer.Run(ctx)
	go batcher.Run(ctx)
	go summarizer.Run(ctx)

	// Periodic offset save
	go func() {
		ticker := time.NewTicker(30 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if err := offsets.Save(); err != nil {
					log.Printf("Error saving offsets: %v", err)
				}
			}
		}
	}()

	log.Printf("Prismrelay started")
	log.Printf("Tailing %s, relaying to %s", cfg.Source.LogDir, cfg.API.Endpoint)
	log.Printf("Batch size: %d, flush interval: %s, summary interval: %s",
		cfg.Batching.Size, cfg.Batching.FlushInterval, cfg.Summary.Interval)

	// Wait for shutdown signal
	done := make(chan os.Signal, 1)
	signal.Notify(done, os.Interrupt, syscall.SIGTERM)
	<-done

	log.Println("Shutting down...")
	cancel()

	// Drain: flush remaining batches and save offsets
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer shutdownCancel()

	batcher.FlushAll(shutdownCtx)

	if err := offsets.Save(); err != nil {
		log.Printf("Error saving offsets on shutdown: %v", err)
	}

	log.Println("Prismrelay stopped")
}
