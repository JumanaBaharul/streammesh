# StreamMesh

[![CI](https://github.com/JumanaBaharul/streammesh/actions/workflows/ci.yml/badge.svg)](https://github.com/JumanaBaharul/streammesh/actions/workflows/ci.yml) · [MIT license](LICENSE) · Go 1.26+

StreamMesh collects telemetry, redacts sensitive fields and routes events to configured destinations. Run a local pipeline with synthetic traffic to inspect what happens when delivery slows down.

## Run the demo

From the repository root, start the engine, generator and statistics service with Docker Compose.

```sh
docker compose up --build
```

In a second terminal, run `docker compose logs stats`. Inspect event counts and queue depth, then run `docker compose down` to stop the demo. See the [demo configuration](examples/demo.yaml) and [Compose services](docker-compose.yml).

## Event flow

```mermaid
flowchart LR
  A[HTTP, syslog, files] --> B[Parse and normalize]
  B --> C[Rules and redaction]
  C --> D[Sink workers]
  D --> E[HTTP, Kafka, S3, file or memory]
  D -->|Delivery failure| F[Bounded retry]
  F -->|Retry| D
  F -->|Exhausted| G[Dead-letter queue]
```

| Component | Where to look |
| --- | --- |
| Source adapters and event parsing | [Sources](internal/source) · [Parsers](internal/parse) |
| Matching, masking and enrichment | [Rules](internal/rules) · [DLP](internal/dlp) · [Enrichment](internal/enrich) |
| Persistence and duplicate detection | [Write-ahead log](internal/wal) · [Deduplication](internal/dedup) |
| Retry and recovery | [Sink workers](internal/pipeline/sinkworker.go) · [Retry policy](internal/retry) · [Dead-letter handling](internal/pipeline/dlq.go) |
| Health, counters and operational endpoints | [Server](internal/server) · [Metrics](internal/metrics) |

The write-ahead log trades throughput for recoverability. A bounded queue limits memory pressure when destinations stall. Retries can deliver an event more than once, so consumers should handle duplicate IDs. The pipeline makes no exactly-once guarantee.

## Development checks

```sh
go build -o streammesh ./cmd/streammesh
go test ./...
go vet ./...
go test -race ./...
```

The race detector needs a supported platform and C toolchain. [CI](.github/workflows/ci.yml) also checks formatting, runs static analysis and benchmarks, and smoke-tests the container.

## Benchmark notes

The original benchmark used the bundled generator on an eight-logical-core Windows workstation. The generator and engine shared the machine. These are recorded single-machine results, not an independently reproduced capacity guarantee.

| Configuration | Sustained ingest | Notes |
|---|---|---|
| Defaults (WAL + dedup on) | **~21.5k events/s** | 24 HTTP workers, 1000-event NDJSON batches; queue depth 0, zero saturated sends |
| WAL disabled | ~29.9k events/s | isolates the write-ahead log as the dominant ingest cost (~30%) |
| dedup disabled (WAL on) | ~20.9k events/s | similar to the default run |

Correctness under the same load: 29,600 events in, **0 false duplicate drops**,
4,271 dropped by the healthcheck-severity rule, 25,329 archived to the sink, emails redacted in
every delivered record.

### Repeat the workload

Start `./streammesh run -config examples/bench.yaml` in one terminal. In another run:

```sh
./streammesh gen -url http://localhost:8081/ingest -rate 120000 -duration 12s -batch 1000 -workers 24
curl -s localhost:8080/stats
```

The requested generator rate is a load target. Measure observed throughput using the counters and elapsed time. Record the hardware, queue pressure and sink configuration alongside any comparison.

## Remaining verification

- Measure per-stage p99 latency under controlled load with a separate generator host.
- Verify external destinations in their intended environments. The local demo does not exercise every adapter.
- Validate recovery during sustained downstream outages before setting delivery targets.
