# Quickstart: DLQ Payload-Safe Logging

## Run kafka-pipeline locally

```bash
docker-compose up -d
export PAYCONDUCTOR_DLQ_DIGEST_KEY="$(openssl rand -base64 32)"
mvn -pl kafka-pipeline spring-boot:run
```

Without the variable, startup fails with
`payconductor.kafka.dlq-digest-key (env PAYCONDUCTOR_DLQ_DIGEST_KEY) is required: …`.

## Build and test

```bash
mvn clean install                                # all modules; failsafe ITs need Docker
mvn -pl kafka-pipeline -am clean verify          # this module only, unit tests + ITs
mvn -pl kafka-pipeline test -Dtest=PayloadDigesterTest
```

## Verify a logged digest

Given a DLQ log event with `dlq_topic`, `dlq_partition`, `dlq_offset`, `dlq_payload_digest` and
`dlq_digest_key_fingerprint`:

1. Take the key whose fingerprint matches from the secret store, and check that it's the right
   one:

   ```bash
   printf %s "$KEY" | base64 -d | shasum -a 256 | cut -c1-8   # must equal dlq_digest_key_fingerprint
   ```

2. Fetch the record's exact value bytes and compute the HMAC:

   ```bash
   kcat -C -b localhost:9092 -t "$TOPIC" -p "$PARTITION" -o "$OFFSET" -c 1 -e -f '%s' \
     | openssl dgst -sha256 -mac HMAC -macopt hexkey:"$(printf %s "$KEY" | base64 -d | xxd -p | tr -d '\n')"
   ```

   The hex output must equal `dlq_payload_digest`.

The `kcat` format `%s` writes the value bytes with nothing appended. Check these commands against a
local broker during implementation.
