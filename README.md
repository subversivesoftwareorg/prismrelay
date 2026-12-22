# Prismrelay

A sidecar for the [Prism](https://github.com/subversivesoftwareorg/prism-go) proxy. Prism writes each user's traffic to its own JSON Lines file. Prismrelay tails those files, sends the entries to an HTTP API in per-user batches, and periodically sends a per-user traffic summary.

## How it works

- **Tailing.** Every poll interval, prismrelay looks for `*.jsonl` files in the log directory. The file name without `.jsonl` is the username, so `alice.jsonl` holds alice's traffic. Only complete, newline-terminated lines are read; a line still being written is picked up on a later poll. Blank lines, lines that are not valid JSON, and lines longer than 1 MB are logged and skipped.
- **Batching.** Entries are grouped per user. A user's batch is sent as soon as it reaches the batch size, and every flush interval all partial batches are sent.
- **Summaries.** Every summary interval, prismrelay sends one summary covering all users who had traffic in that period.
- **Offsets.** The byte offset read so far in each file is saved to `offsets.json` in the state directory every 30 seconds and on shutdown, so a restart resumes where it left off. If a file is replaced while prismrelay is running, or becomes shorter than the saved offset, it is read again from the start.

## Building

Requires Go 1.25.5 or later.

```bash
go build -o prismrelay .
go test ./...
```

## Configuration

Prismrelay reads its configuration from a YAML file when started with `-config`, and from environment variables otherwise. The two are not merged: with `-config`, environment variables are ignored. Without `-config`, `PRISMRELAY_API_ENDPOINT` must be set or prismrelay exits with an error.

```bash
prismrelay -config config.yaml   # use a config file
prismrelay                       # use PRISMRELAY_* environment variables
prismrelay help                  # print usage
```

| YAML key | Environment variable | Default | Meaning |
|---|---|---|---|
| `api.endpoint` | `PRISMRELAY_API_ENDPOINT` | (required) | Base URL of the API, without a trailing slash, e.g. `http://prismapi:8080` |
| `api.key` | `PRISMRELAY_API_KEY` | (none) | If set, sent as `Authorization: Bearer <key>` |
| `api.timeout` | `PRISMRELAY_API_TIMEOUT` | `10s` | Timeout for each HTTP request |
| `api.max_retries` | `PRISMRELAY_MAX_RETRIES` | `3` | Total attempts per request, including the first |
| `source.log_dir` | `PRISMRELAY_LOG_DIR` | `/data/logs` | Directory where Prism writes its `<user>.jsonl` files |
| `source.poll_interval` | `PRISMRELAY_POLL_INTERVAL` | `2s` | How often to check the log files for new lines |
| `batching.size` | `PRISMRELAY_BATCH_SIZE` | `100` | Number of entries that triggers an immediate send for a user |
| `batching.flush_interval` | `PRISMRELAY_FLUSH_INTERVAL` | `5s` | How often partial batches are sent |
| `summary.interval` | `PRISMRELAY_SUMMARY_INTERVAL` | `5m` | Length of each summary period |
| `summary.top_n` | `PRISMRELAY_SUMMARY_TOP_N` | `10` | Number of domains in each user's `top_domains` list |
| `state.directory` | `PRISMRELAY_STATE_DIR` | `/data/state` | Where `offsets.json` is kept; must be writable and should persist across restarts |

Durations use Go syntax (`500ms`, `2s`, `5m`). A value of zero, or a key left out, means the default.

[`config.yaml`](config.yaml) is an example file with an example endpoint and every other key set to its default. Prefer `PRISMRELAY_API_KEY` over putting the key in a config file.

## API

Prismrelay sends `POST` requests with a JSON body and `Content-Type: application/json`. Any status of 400 or above counts as a failure. A response body is optional, but if there is one it must be JSON: a successful status with a body that is not JSON also counts as a failure, and the request is retried.

### `POST /api/v1/logs`

One user's batch of log entries. Each entry has the fields Prism writes to its log files.

```json
{
  "user": "alice",
  "entries": [
    {"timestamp": "2026-01-15T10:30:00Z", "method": "GET", "host": "example.com", "path": "/api/data", "user_agent": "curl/8.0"},
    {"timestamp": "2026-01-15T10:30:05Z", "method": "CONNECT", "host": "secure.example.com:443", "headers": {"Referer": "https://example.com/"}}
  ]
}
```

A response body, if any, looks like `{"accepted": 2}`; prismrelay does not act on its contents.

### `POST /api/v1/summaries`

Per-user statistics for one summary period.

```json
{
  "generated_at": "2026-01-15T10:35:00Z",
  "period_start": "2026-01-15T10:30:00Z",
  "period_end": "2026-01-15T10:35:00Z",
  "users": {
    "alice": {
      "total_requests": 2,
      "host_counts": {"example.com": 1, "secure.example.com:443": 1},
      "method_counts": {"GET": 1, "CONNECT": 1},
      "top_domains": [{"domain": "example.com", "count": 1}, {"domain": "secure.example.com", "count": 1}],
      "activity_timeline": [{"minute": "2026-01-15T10:30:00Z", "count": 2}]
    }
  }
}
```

`top_domains` combines hosts that differ only by port and lists the busiest first. `activity_timeline` counts requests per minute, using each entry's `timestamp`. Users with no traffic in the period are left out, and no summary is sent for a period with no traffic. A response body, if any, looks like `{"accepted": true}`.

### Failures and delivery

- Network errors and 5xx responses are retried with exponential backoff (1s, 2s, 4s, and so on, capped at 30s, plus up to 10% jitter) until `max_retries` attempts have been made. 4xx responses are not retried within a send.
- A batch that still fails, whatever the reason (including a 4xx), stays in memory and is sent again, ahead of newer entries, with that user's next send. A summary that fails is folded into the next period's summary.
- Offsets record what has been read from the log files, not what the API has accepted. On a clean shutdown (SIGINT or SIGTERM), prismrelay spends up to 5 seconds flushing pending batches and then saves offsets; entries that could not be delivered in that time are dropped. After a crash, lines read since the last offset save (up to about 30 seconds' worth) are read again, so some entries may be sent twice, and entries read before that save that were still waiting in memory are lost.

## Deployment

### Docker

```bash
docker build -t prismrelay .

docker run -d --name prismrelay \
  -e PRISMRELAY_API_ENDPOINT=http://prismapi:8080 \
  -e PRISMRELAY_API_KEY="$PRISMRELAY_API_KEY" \
  -v /path/to/prism/logs:/data/logs:ro \
  -v prismrelay-state:/data/state \
  prismrelay
```

The image runs as a non-root user with UID 1000. It needs read access to Prism's log directory and write access to the state directory. Prismrelay only reads the log files, so the log directory can be mounted read-only.

### Docker Compose

[`docker-compose.yaml`](docker-compose.yaml) runs prismrelay with a `logs` volume for Prism's log files and a `state` volume for offsets. It expects the API at `http://prismapi:8080` and does not start Prism or the API itself. Point Prism's log directory at the same `logs` volume (Prism also writes to `/data/logs` by default), and change `PRISMRELAY_API_ENDPOINT` to wherever your API runs.
