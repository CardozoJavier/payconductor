# PayConductor

An event-driven payment orchestration platform built with a microservices architecture.

## Services

| Service | Framework | Role |
|---|---|---|
| `payment-service` | Spring Boot | Command side (CQRS) — handles payment lifecycle (init, auth, capture, refund) |
| `kafka-pipeline` | Spring Boot | Outbox pattern, idempotent consumers, dead letter queue |
| `projection-service` | Quarkus | Query side (CQRS) — maintains read-optimized payment views |
| `iso-adapter` | Spring Boot | Translates between ISO 8583 and ISO 20022 formats |
| `reconciliation-job` | Spring Batch | Reconciles processed payments against settlement files |

## Tech Stack

- **Java 21**, Maven multi-module
- **Spring Boot 3** / **Quarkus 3**
- **Kafka** with Schema Registry
- **PostgreSQL** (per-service databases) + **Flyway**
- **Redis** for distributed locks/caching
- **OpenTelemetry** + Jaeger, Prometheus, Grafana

## Prerequisites

- Docker & Docker Compose
- Java 21
- Maven 3.9+

## Getting Started

```bash
# 1. Start infrastructure (Kafka, PostgreSQL, Redis, observability stack)
docker-compose up -d

# 2. Build all modules
mvn clean install

# 3. Run services
mvn -pl payment-service spring-boot:run
mvn -pl kafka-pipeline spring-boot:run
mvn -pl projection-service quarkus:dev
mvn -pl iso-adapter spring-boot:run
mvn -pl reconciliation-job spring-boot:run
```

## Monitoring

| Tool | URL |
|---|---|
| Jaeger (tracing) | http://localhost:16686 |
| Prometheus | http://localhost:9090 |
| Grafana | http://localhost:3000 (admin/admin) |
| Schema Registry | http://localhost:8081 |

## Operations

### Verifying a DLQ digest

`kafka-pipeline` logs one ERROR event per dead-lettered record, from logger
`io.payconductor.pipeline.infrastructure.dlq.DeadLetterQueueConsumer`, without the record's
content. The event carries the record's coordinates (`dlq_topic`, `dlq_partition`, `dlq_offset`),
`dlq_payload_digest` (HMAC-SHA-256 of the exact value bytes, lowercase hex) and
`dlq_digest_key_fingerprint` (the first 8 hex characters of the SHA-256 of the decoded digest key).
To confirm that a record in the topic is the one a line refers to:

1. Set `KEY` to the base64 digest key whose fingerprint matches, from the secret store (for a local
   run, `KEY="$PAYCONDUCTOR_DLQ_DIGEST_KEY"`), and check that it's the right one:

   ```bash
   printf %s "$KEY" | base64 -d | shasum -a 256 | cut -c1-8   # must equal dlq_digest_key_fingerprint
   ```

2. Set `TOPIC`, `PARTITION` and `OFFSET` from `dlq_topic`, `dlq_partition` and `dlq_offset`, then
   fetch the record's exact value bytes and compute the HMAC:

   ```bash
   kcat -C -b localhost:9092 -t "$TOPIC" -p "$PARTITION" -o "$OFFSET" -c 1 -e -f '%s' \
     | openssl dgst -sha256 -mac HMAC -macopt hexkey:"$(printf %s "$KEY" | base64 -d | xxd -p | tr -d '\n')" -r
   ```

   The first field of the output must equal `dlq_payload_digest`. `-b` takes the cluster's bootstrap
   servers; `localhost:9092` is the local stack.

   Without a local `kcat`, run it from Docker on the compose network, where the broker is
   `kafka:29092`:

   ```bash
   docker run --rm --platform linux/amd64 --network payconductor_default edenhill/kcat:1.7.1 \
       -C -b kafka:29092 -t "$TOPIC" -p "$PARTITION" -o "$OFFSET" -c 1 -e -f '%s' \
     | openssl dgst -sha256 -mac HMAC -macopt hexkey:"$(printf %s "$KEY" | base64 -d | xxd -p | tr -d '\n')" -r
   ```

Notes:

- The `kcat` format `%s` writes the value bytes with nothing appended, so the digest covers exactly
  the stored bytes, non-UTF-8 values included. Don't add `-t` to `docker run`: a TTY rewrites line
  endings.
- `-r` makes OpenSSL 3 and LibreSSL both print `<digest> *stdin`. Without it, OpenSSL 3 prints
  `SHA2-256(stdin)= <digest>`.
- The image is linux/amd64 only. `--platform` silences Docker's emulation warning on arm64 hosts.
  The network is `<checkout directory>_default`; `docker network ls` shows it.
- A `dlq_payload_digest` of `<null>` is a tombstone: there are no value bytes to check.
- After a key rotation, lines carry the fingerprint of the key that produced them. Verify each line
  with the key that matches its fingerprint. A line whose key has been destroyed can't be verified.
- The hex key is on the `openssl` command line while it runs, so other users of the host can read it
  with `ps`. Run the check on a single-user machine.

The local walkthrough, including producing a test record, is in
[`specs/001-dlq-safe-logging/quickstart.md`](specs/001-dlq-safe-logging/quickstart.md).
