# hooksink

Rotating webhook sink for append-only payload capture. It listens for HTTP POST requests, writes each body as a newline-delimited record, and starts a new file before the current one grows past `--max-bytes`.

## Quick start

```sh
go install github.com/7xnxa62g/hooksink@latest
hooksink --dir inbox --max-bytes 1048576 --addr 127.0.0.1:8080
```

Send a payload:

```sh
curl -sS -X POST http://127.0.0.1:8080/hook \
  -H 'Content-Type: application/json' \
  -d '{"event":"cron.completed","job":"nightly"}'
```

Expected response:

```json
{"bytes":40,"file":"inbox/hooks-000001.log"}
```

The file contains the raw request body followed by a newline. Payloads are not parsed or re-encoded.

## How it works

The server accepts `POST /hook` and copies the body into the active sink file. Before each append it compares the projected file size with `--max-bytes`; if the record would cross the limit, it closes the current file and opens the next sequence number.

File names use six digits: `hooks-000001.log`, `hooks-000002.log`, and so on. On restart the sink scans the directory and continues after the highest existing sequence, so records are not mixed into an old file.

`GET /healthz` returns `ok` when the process is running.

## Options

| Flag | Default | Purpose |
| --- | --- | --- |
| `--dir` | `inbox` | Directory for append-only sink files |
| `--max-bytes` | `1048576` | Rotate before a file exceeds this size |
| `--addr` | `127.0.0.1:8080` | HTTP listen address |

The request body limit is 10 MiB. Empty payloads and non-POST requests are rejected before the sink is touched.

## Output format

Each line is one webhook body with a trailing newline. Because bodies may contain newlines, treat files as byte streams or delimit records by request boundaries when replaying. A payload larger than `--max-bytes` is written to its own file rather than rejected.

## Project layout

- `main.go` - CLI flags, HTTP server, and request handler
- `sink.go` - append, size check, rotation, and restart sequencing
- `sink_test.go` - rotation, oversize, concurrency, and restart tests

## Development and tests

```sh
go test ./...
go vet ./...
```

## Limitations and license

The sink is single-process and relies on filesystem ordering. It does not provide authentication, retries, or a durable queue; put it behind your existing ingress controls. Released under the MIT license.
