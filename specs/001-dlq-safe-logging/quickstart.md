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

The runbook for checking a logged line against its record (key fingerprint, payload digest and
size) is [Verifying a DLQ digest](../../README.md#verifying-a-dlq-digest) in the README, which is
its only copy. The key's format, rollout and rotation rules are in
[Configuration](../../README.md#kafka-pipeline) there and in
[`contracts/configuration.md`](contracts/configuration.md).

## Try it locally

With kafka-pipeline running as above, produce a record to the DLQ topic, then verify the line it
logs with the README runbook, using `KEY="$PAYCONDUCTOR_DLQ_DIGEST_KEY"`:

```bash
printf %s '{"paymentId":"pay_local_01","status":"FAILED"}' \
  | docker run -i --rm --platform linux/amd64 --network payconductor_default edenhill/kcat:1.7.1 \
      -P -b kafka:29092 -t payment.events.dlq -k pay_local_01
```

`kcat -P` sends each input line as one record, so the payload must not contain a newline.
