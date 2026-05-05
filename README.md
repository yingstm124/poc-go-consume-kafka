# Activity Log Consumer — Go + Kafka POC

## Architecture

```
User manually create message via kakfa UI
    ↓ produces
Kafka topic: activity-logs
    ↓ consume
Go Consumer (this service)
    ↓ write
data/activity_logs.json
```

---

## Tech stack

| Layer | Tech |
|---|---|
| Message broker | Apache Kafka 7.6.0 (KRaft mode, no Zookeeper) |
| Producer (POC) | kafka-console-producer (Docker built-in) |
| Consumer | Go 1.22 + franz-go v1.17.0 |
| Storage | NDJSON flat file (`data/activity_logs.json`) |
| Local UI | Kafka UI at http://localhost:8080 |

---


## 📂 Project Structure

```text
├── cmd/                         # Entry point for the application
│   └── activity-log-consumer/
│       └── main.go              # Starts the consumer service
├── deployments/                 # Infrastructure and environment setup
│   └── docker-compose.yml       # Starts Kafka and Kafka UI
├── internal/                    # Private application code (business logic)
│   ├── config/                  # Configuration & environment variable handling
│   ├── consumer/                # Kafka consumer implementation
│   ├── model/                   # Data structures (e.g., ActivityLog)
│   └── store/                   # Data persistence logic (JSON/NDJSON)
├── data/                        # Runtime output (ignored by git)
├── go.mod                       # Module definition and dependencies
├── go.sum                       # Dependency checksums
├── .gitignore                   # Files to exclude from version control
└── README.md                    # Project documentation
````


## Prerequisites

- Docker Desktop running
- Go 1.22 or later — download at https://go.dev/dl

Verify Go is installed:
```bash
go version
```

---

## Quick start

```bash
# 1. start Kafka
docker compose -f deployments/docker-compose.yml up -d

# 2. create topics via Kafka UI

# 3. install dependencies and run consumer
go mod tidy
go run ./cmd/activity-log-consumer

# 4. create message to produce via Kafka UI

# 5. watch the output file
tail -f data/activity_logs.json
```

---

## Example Message

```json
{
  "id": "log-001",
  "activity_type": "LOGIN",
  "activity_detail": "User logged in via web browser",
  "error_code": "",
  "error_message": ""
}
```

## Environment variables

Override any default without changing code:

| Variable | Default | Description |
|---|---|---|
| `KAFKA_BROKER` | `localhost:9092` | Kafka bootstrap server address |
| `KAFKA_TOPIC` | `activity-logs` | Topic to consume from |
| `KAFKA_GROUP` | `activity-log-consumer` | Consumer group ID |
| `OUTPUT_FILE` | `data/activity_logs.json` | Output file path |

Mac / Linux:
```bash
KAFKA_BROKER=10.0.0.5:9092 KAFKA_TOPIC=my-logs go run ./cmd/activity-log-consumer
```

Windows PowerShell:
```powershell
$env:KAFKA_BROKER="10.0.0.5:9092"
$env:KAFKA_TOPIC="my-logs"
go run ./cmd/activity-log-consumer
```

Windows CMD:
```cmd
set KAFKA_BROKER=10.0.0.5:9092
set KAFKA_TOPIC=my-logs
go run ./cmd/activity-log-consumer
```

---

## Topics

| Topic | Partitions | Retention | Purpose |
|---|---|---|---|
| `activity-logs` | 3 | 24 hours | main activity log stream |
| `activity-logs-dlq` | 1 | 7 days | failed / unprocessable messages |

---

## Consumer behaviour

- **Batch processing** — collects all records from a poll fetch, writes them together, then commits offsets once. More efficient than one write per message.
- **Offset commit after write** — offsets are only committed after a successful file write. If the write fails, Kafka redelivers the batch. No data loss.
- **Bad message handling** — if a message is not valid JSON or is missing required fields (`id`, `activity_type`), the consumer logs a warning and skips it. The consumer does not crash.
- **Graceful shutdown** — on Ctrl+C or SIGTERM the consumer finishes its current batch before exiting. No partial writes.
- **Thread-safe writes** — the file writer uses a mutex so multiple goroutines can write concurrently without corrupting the file.
- **Append-only** — existing records are never modified or deleted.

---

## Console output explained

```
[consumer] started broker=localhost:9092 topic=activity-logs group=activity-log-consumer output=data/activity_logs.json
```
Consumer connected to Kafka and is waiting for messages.

```
[consumer] wrote batch size=8 total=8
```
Processed a batch of 8 messages. 8 total written this session.

```
[consumer] bad record offset=12 partition=0: missing required field: activity_type — raw: {...}
```
One message was skipped — missing a required field. Consumer continues.

```
[consumer] stopped — total records written: 42
```
Clean shutdown complete.

---

## Sending test messages manually

Single message:
```bash
echo '{"id":"log-001","activity_type":"LOGIN","activity_detail":"User logged in","error_code":"","error_message":""}' | \
  docker exec -i kafka kafka-console-producer \
  --bootstrap-server localhost:9092 \
  --topic activity-logs
```

Error event:
```bash
echo '{"id":"log-002","activity_type":"LOGIN","activity_detail":"Failed login attempt","error_code":"AUTH_001","error_message":"Invalid password"}' | \
  docker exec -i kafka kafka-console-producer \
  --bootstrap-server localhost:9092 \
  --topic activity-logs
```

Or run the included script to send 8 varied test messages at once:
```bash
./send-test-logs.sh
```

---

## Kafka UI

Open http://localhost:8080 to:
- Browse topics and see message count
- Inspect individual messages
- Monitor consumer group lag
- Check partition assignment

---

## Build a standalone binary

For deployment without the Go toolchain installed:

Mac / Linux:
```bash
go build -o consumer cmd/main.go
./consumer
```

Windows:
```bash
go build -o consumer.exe cmd/main.go
consumer.exe
```

Cross-compile for Windows from Mac/Linux:
```bash
GOOS=windows GOARCH=amd64 go build -o consumer.exe cmd/main.go
```

---

## Run as a Windows Service (production deployment)

```cmd
sc create ActivityLogConsumer binPath="C:\services\consumer.exe"
sc description ActivityLogConsumer "Kafka activity log consumer"
sc start ActivityLogConsumer
```

Set env vars for the service before starting:
```cmd
sc create ActivityLogConsumer binPath="C:\services\consumer.exe" start=auto
reg add "HKLM\SYSTEM\CurrentControlSet\Services\ActivityLogConsumer\Environment" /v KAFKA_BROKER /t REG_SZ /d "10.0.0.5:9092"
reg add "HKLM\SYSTEM\CurrentControlSet\Services\ActivityLogConsumer\Environment" /v OUTPUT_FILE /t REG_SZ /d "C:\logs\activity_logs.json"
```

---

## Next steps when moving to production

1. **Replace JSON file with real DB** — swap `pkg/store/json_store.go` with a DB writer (SQL Server, PostgreSQL). The consumer and model packages stay unchanged.
2. **Add bulk INSERT** — instead of inserting one record at a time, batch insert 100–500 records per query for much higher DB throughput.
3. **Add retry + DLQ** — wrap the store write in retry logic. On final failure publish the message to `activity-logs-dlq` instead of skipping it.
4. **Replace console producer with .NET Core** — add `Confluent.Kafka` NuGet to the API, produce to `activity-logs` topic from `IHostedService` or directly in the controller after the action completes.
5. **Add Prometheus metrics** — expose `/metrics` endpoint with `messages_processed_total`, `consumer_lag`, `error_total` counters for Grafana dashboards.
6. **Register as Windows Service** — use the `sc create` commands above to run the consumer as a managed service that survives server reboots.
