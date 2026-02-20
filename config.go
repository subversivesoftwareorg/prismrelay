package main

import (
	"fmt"
	"os"
	"strconv"
	"time"

	"gopkg.in/yaml.v3"
)

type Config struct {
	Source  SourceConfig  `yaml:"source"`
	API     APIConfig     `yaml:"api"`
	Batching BatchConfig  `yaml:"batching"`
	Summary SummaryConfig `yaml:"summary"`
	State   StateConfig   `yaml:"state"`
}

type SourceConfig struct {
	LogDir       string        `yaml:"log_dir"`
	PollInterval time.Duration `yaml:"poll_interval"`
}

type APIConfig struct {
	Endpoint   string        `yaml:"endpoint"`
	Key        string        `yaml:"key"`
	Timeout    time.Duration `yaml:"timeout"`
	MaxRetries int           `yaml:"max_retries"`
}

type BatchConfig struct {
	Size          int           `yaml:"size"`
	FlushInterval time.Duration `yaml:"flush_interval"`
}

type SummaryConfig struct {
	Interval time.Duration `yaml:"interval"`
	TopN     int           `yaml:"top_n"`
}

type StateConfig struct {
	Directory string `yaml:"directory"`
}

func LoadConfig(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("reading config file: %w", err)
	}

	var cfg Config
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		return nil, fmt.Errorf("parsing config file: %w", err)
	}

	return applyDefaultsAndValidate(&cfg)
}

// LoadConfigFromEnv loads configuration from PRISMRELAY_ environment variables.
func LoadConfigFromEnv() (*Config, error) {
	cfg := &Config{}

	cfg.API.Endpoint = os.Getenv("PRISMRELAY_API_ENDPOINT")
	cfg.API.Key = os.Getenv("PRISMRELAY_API_KEY")
	cfg.Source.LogDir = os.Getenv("PRISMRELAY_LOG_DIR")
	cfg.State.Directory = os.Getenv("PRISMRELAY_STATE_DIR")

	if v := os.Getenv("PRISMRELAY_POLL_INTERVAL"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil {
			return nil, fmt.Errorf("invalid PRISMRELAY_POLL_INTERVAL: %w", err)
		}
		cfg.Source.PollInterval = d
	}

	if v := os.Getenv("PRISMRELAY_BATCH_SIZE"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil {
			return nil, fmt.Errorf("invalid PRISMRELAY_BATCH_SIZE: %w", err)
		}
		cfg.Batching.Size = n
	}

	if v := os.Getenv("PRISMRELAY_FLUSH_INTERVAL"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil {
			return nil, fmt.Errorf("invalid PRISMRELAY_FLUSH_INTERVAL: %w", err)
		}
		cfg.Batching.FlushInterval = d
	}

	if v := os.Getenv("PRISMRELAY_SUMMARY_INTERVAL"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil {
			return nil, fmt.Errorf("invalid PRISMRELAY_SUMMARY_INTERVAL: %w", err)
		}
		cfg.Summary.Interval = d
	}

	if v := os.Getenv("PRISMRELAY_SUMMARY_TOP_N"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil {
			return nil, fmt.Errorf("invalid PRISMRELAY_SUMMARY_TOP_N: %w", err)
		}
		cfg.Summary.TopN = n
	}

	if v := os.Getenv("PRISMRELAY_API_TIMEOUT"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil {
			return nil, fmt.Errorf("invalid PRISMRELAY_API_TIMEOUT: %w", err)
		}
		cfg.API.Timeout = d
	}

	if v := os.Getenv("PRISMRELAY_MAX_RETRIES"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil {
			return nil, fmt.Errorf("invalid PRISMRELAY_MAX_RETRIES: %w", err)
		}
		cfg.API.MaxRetries = n
	}

	return applyDefaultsAndValidate(cfg)
}

// HasEnvConfig returns true if PRISMRELAY_API_ENDPOINT is set (minimum required env config).
func HasEnvConfig() bool {
	return os.Getenv("PRISMRELAY_API_ENDPOINT") != ""
}

func applyDefaultsAndValidate(cfg *Config) (*Config, error) {
	// Defaults
	if cfg.Source.LogDir == "" {
		cfg.Source.LogDir = "/data/logs"
	}
	if cfg.Source.PollInterval == 0 {
		cfg.Source.PollInterval = 2 * time.Second
	}
	if cfg.Batching.Size == 0 {
		cfg.Batching.Size = 100
	}
	if cfg.Batching.FlushInterval == 0 {
		cfg.Batching.FlushInterval = 5 * time.Second
	}
	if cfg.Summary.Interval == 0 {
		cfg.Summary.Interval = 5 * time.Minute
	}
	if cfg.Summary.TopN == 0 {
		cfg.Summary.TopN = 10
	}
	if cfg.State.Directory == "" {
		cfg.State.Directory = "/data/state"
	}
	if cfg.API.Timeout == 0 {
		cfg.API.Timeout = 10 * time.Second
	}
	if cfg.API.MaxRetries == 0 {
		cfg.API.MaxRetries = 3
	}

	// Validate
	if cfg.API.Endpoint == "" {
		return nil, fmt.Errorf("api endpoint is required")
	}

	return cfg, nil
}
