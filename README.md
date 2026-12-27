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

# 2. Build all modules. The kafka-pipeline integration tests run against Testcontainers, so Docker
#    must be running: without it the build fails instead of skipping them.
mvn clean install

# 3. Run services
mvn -pl payment-service spring-boot:run
export PAYCONDUCTOR_DLQ_DIGEST_KEY="$(openssl rand -base64 32)"   # required, see Configuration
mvn -pl kafka-pipeline spring-boot:run
mvn -pl projection-service quarkus:dev
mvn -pl iso-adapter spring-boot:run
mvn -pl reconciliation-job spring-boot:run
```

## Configuration

### kafka-pipeline

`kafka-pipeline` needs a DLQ digest key, the HMAC key behind each dead-lettered record's
`dlq_payload_digest` (see [Verifying a DLQ digest](#verifying-a-dlq-digest)). It doesn't start
without one.

- **Setting**: `payconductor.kafka.dlq-digest-key`, supplied through the environment variable
  `PAYCONDUCTOR_DLQ_DIGEST_KEY`. No committed file carries a value, and the empty placeholder
  default is rejected.
- **Format**: standard base64 (RFC 4648) of at least 32 random bytes. Generate it with
  `openssl rand -base64 32`. Whitespace around the value is ignored; whitespace or a line break
  inside it is rejected. `openssl rand -base64` wraps its output every 64 characters, so more than
  48 bytes (`openssl rand -base64 64`, for example) gives a two-line value that fails startup. For a
  longer key, encode without wrapping: `openssl rand 64 | openssl base64 -A` (`openssl rand` itself
  has no `-A`). Use only `openssl` output: Spring resolves `${…}` inside the value, and a value
  containing `${` fails with an error that quotes it.
- **Startup failure**: a missing, blank, non-base64 or too-short key fails startup during context
  refresh, before any listener container starts, so no record is consumed and no offset is
  committed. The error names the setting and never the value:
  `payconductor.kafka.dlq-digest-key (env PAYCONDUCTOR_DLQ_DIGEST_KEY) is required: …`,
  `… must be standard base64 (RFC 4648)` or `… must decode to at least 32 bytes`.
- **Deployed environments**: the secret store is the source, injected as
  `PAYCONDUCTOR_DLQ_DIGEST_KEY`. Never commit a key.
- **Rollout**: provision the secret in every environment before deploying a kafka-pipeline build
  that requires it. Without it, kafka-pipeline fails on startup and restarts in a loop.
- **Rotation**: replace the value in the secret store and restart kafka-pipeline. Each DLQ log line
  carries `dlq_digest_key_fingerprint`, which identifies the key that produced its digest. Keep
  retired keys in the secret store for as long as their log lines must stay verifiable.
- **Logging**: console output is Spring Boot's logstash JSON
  (`logging.structured.format.console: logstash`), with the DLQ line's `dlq_*` fields as top-level
  members. A profile that switches to a plain-text pattern must include `%kvp` to keep them as
  key-value pairs. Without it, they appear only in the message text, which repeats every field as
  `name=value`.

## Monitoring

| Tool | URL |
|---|---|
| Jaeger (tracing) | http://localhost:16686 |
| Prometheus | http://localhost:9090 |
| Grafana | http://localhost:3000 (admin/admin) |
| Schema Registry | http://localhost:8081 |

## External checks

[Checkly](https://www.checklyhq.com) API checks in `__checks__/` call PayConductor from outside the
network. There is one so far, on `payment-service` health. Running it takes:

- Node.js 22.13 or later
- [`cloudflared`](https://developers.cloudflare.com/cloudflare-one/networks/connectors/cloudflare-tunnel/downloads/),
  for a local run
- `CHECKLY_API_KEY` and `CHECKLY_ACCOUNT_ID`, in the environment or in `.env`, which is git-ignored

Checkly calls the service from its own cloud, so a local run needs a public URL. A Cloudflare quick
tunnel gives a temporary one:

```bash
npm ci

# 1. Run payment-service with only a bare health status exposed
docker-compose up -d postgres
mvn -pl payment-service -am package -DskipTests
java -jar payment-service/target/payment-service-1.0.0-SNAPSHOT.jar \
    --management.endpoint.health.show-details=never \
    --management.endpoints.web.exposure.include=health

# 2. In a second terminal, open the tunnel; it prints the public URL
cloudflared tunnel --url http://localhost:8080

# 3. In a third terminal, run the checks
npx checkly test -e PAYMENT_SERVICE_URL=https://<name>.trycloudflare.com
```

The tunnel publishes every endpoint of the service without authentication. Close it when the run ends.

## Operations

### Verifying a DLQ digest

`kafka-pipeline` logs one ERROR event per dead-lettered record, from logger
`io.payconductor.pipeline.infrastructure.dlq.DeadLetterQueueConsumer`, without the record's
content. The event carries the record's coordinates (`dlq_topic`, `dlq_partition`, `dlq_offset`),
`dlq_payload_size` (the byte length of the value), `dlq_payload_digest` (HMAC-SHA-256 of the exact
value bytes, lowercase hex) and `dlq_digest_key_fingerprint` (the first 8 hex characters of the
SHA-256 of the decoded digest key). To confirm that a record in the topic is the one a line refers
to:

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

   The first field of the output must equal `dlq_payload_digest`.

3. Fetch it again and count the bytes:

   ```bash
   kcat -C -b localhost:9092 -t "$TOPIC" -p "$PARTITION" -o "$OFFSET" -c 1 -e -f '%s' | wc -c   # must equal dlq_payload_size
   ```

`-b` takes the cluster's bootstrap servers; `localhost:9092` is the local stack. A cluster that
requires TLS or SASL also needs kcat client config: `-F <file>` with the librdkafka properties, or
`-X security.protocol=…` and the matching `ssl.*` or `sasl.*` properties. Prefer `-F`, because `-X`
values are visible in `ps`.

Without a local `kcat`, run it from Docker on the compose network, where the broker is
`kafka:29092`:

```bash
docker run --rm --platform linux/amd64 --network payconductor_default edenhill/kcat:1.7.1 \
    -C -b kafka:29092 -t "$TOPIC" -p "$PARTITION" -o "$OFFSET" -c 1 -e -f '%s' \
  | openssl dgst -sha256 -mac HMAC -macopt hexkey:"$(printf %s "$KEY" | base64 -d | xxd -p | tr -d '\n')" -r

docker run --rm --platform linux/amd64 --network payconductor_default edenhill/kcat:1.7.1 \
    -C -b kafka:29092 -t "$TOPIC" -p "$PARTITION" -o "$OFFSET" -c 1 -e -f '%s' | wc -c
```

Notes:

- The `kcat` format `%s` writes the value bytes with nothing appended, so the digest and the byte
  count cover exactly the stored bytes, non-UTF-8 values included. Don't add `-t` to `docker run`:
  a TTY rewrites line endings.
- `-r` makes OpenSSL 3 and LibreSSL both print `<digest> *stdin`. Without it, OpenSSL 3 prints
  `SHA2-256(stdin)= <digest>`.
- The image is linux/amd64 only. `--platform` silences Docker's emulation warning on arm64 hosts.
  The network is `<checkout directory>_default`; `docker network ls` shows it.
- A `dlq_payload_size` and `dlq_payload_digest` of `<null>` is a tombstone: there are no value
  bytes to check. An empty value logs size `0` and still has a digest.
- After a key rotation, lines carry the fingerprint of the key that produced them. Verify each line
  with the key that matches its fingerprint. A line whose key has been destroyed can't be verified.
- The hex key is on the `openssl` command line while it runs, so other users of the host can read it
  with `ps`. Run the check on a single-user machine.

The local walkthrough, including producing a test record, is in
[`specs/001-dlq-safe-logging/quickstart.md`](specs/001-dlq-safe-logging/quickstart.md).
