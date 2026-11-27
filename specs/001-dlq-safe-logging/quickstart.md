# Quickstart: DLQ Payload-Safe Logging

## Run kafka-pipeline locally

```bash
docker-compose up -d kafka postgres              # the only services kafka-pipeline needs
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

## Try it locally

With kafka-pipeline running as above, produce a record to the DLQ topic, then verify the line it
logs with the steps above, using `KEY="$PAYCONDUCTOR_DLQ_DIGEST_KEY"`:

```bash
printf %s '{"paymentId":"pay_local_01","status":"FAILED"}' \
  | docker run -i --rm --platform linux/amd64 --network payconductor_default edenhill/kcat:1.7.1 \
      -P -b kafka:29092 -t payment.events.dlq -k pay_local_01
```

`kcat -P` sends each input line as one record, so the payload must not contain a newline.
