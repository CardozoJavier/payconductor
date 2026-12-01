# Quickstart: Projection Consumer Payload-Safe Logging

Run every command from the repository root. Prerequisites are those in the README: Java 21,
Maven 3.9+, and a running Docker daemon for the integration tests.

## Build and test

```bash
# projection-service only. Surefire runs ConsumedRecordLogLineTest; failsafe runs
# PaymentEventConsumerIT against Testcontainers Kafka and Postgres. The IT class takes about
# 30-40 s, including container start and boot.
mvn -pl projection-service verify

# The integration test on its own
mvn -pl projection-service verify -Dit.test=PaymentEventConsumerIT

# The build gate: every module, unit tests and ITs
mvn clean install
```

The IT binds a random HTTP port, so it can run while `docker-compose up -d` has schema-registry on
8081.

## Verify the consumption settings are unchanged (US2 AS3)

```bash
git diff --exit-code main -- projection-service/src/main/resources/application.properties
```

Expected: no output and exit status 0.

- **What the diff proves**: the channel's topic, group, deserialisers, offset reset, commit strategy
  and failure strategy come from that file or the connector's defaults. An identical file means
  those settings are identical.
- **What it doesn't prove**: the acknowledgement strategy comes from the consumer method, not that
  file. It stays POST_PROCESSING because:
  - the first parameter is still the `String` payload (research.md R3);
  - `@Acknowledgment(Acknowledgment.Strategy.POST_PROCESSING)` on `onPaymentEvent` now states it.

## Verify the runtime classpath is unchanged (research.md R13)

Run on `main`, then on the feature branch, and compare the two lists:

```bash
mvn -q -pl projection-service dependency:list -DincludeScope=runtime -DoutputFile="$PWD/runtime-deps-$(git branch --show-current).txt"
diff <(sed -E 's/\x1b\[[0-9;]*m//g' runtime-deps-main.txt | sort) \
     <(sed -E 's/\x1b\[[0-9;]*m//g' runtime-deps-002-projection-safe-logging.txt | sort)
```

Expected: no differences. The four new dependencies are test-scoped and shift no runtime version.
Delete the two list files afterwards.

## Local check against the compose stack (optional)

1. Start the broker and the database:

   ```bash
   docker-compose up -d kafka postgres
   ```

2. Start projection-service in dev mode. It logs DEBUG for `io.payconductor`, as in production:

   ```bash
   mvn -pl projection-service quarkus:dev
   ```

3. In another terminal, send an event that carries a recognisable idempotency key:

   ```bash
   printf '%s' '{"eventType":"PaymentInitiated","idempotencyKey":"quickstart-check-7f3a"}' \
     | docker run --rm -i --platform linux/amd64 --network payconductor_default edenhill/kcat:1.7.1 \
         -P -b kafka:29092 -t payment.events
   ```

4. In the dev-mode console, expect one line like this:

   ```text
   DEBUG [io.pay.pro.inf.con.PaymentEventConsumer] (executor-thread-1) Received payment event: topic=payment.events partition=0 offset=0 payload_size=73
   ```

   `quickstart-check-7f3a` must not appear anywhere in the output. The partition and offset depend
   on what the topic already holds; 73 is the byte length of the value sent above.
