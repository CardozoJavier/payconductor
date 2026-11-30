# Contract: kafka-pipeline digest-key configuration

| Item | Value |
|---|---|
| Property | `payconductor.kafka.dlq-digest-key` |
| Environment variable (documented) | `PAYCONDUCTOR_DLQ_DIGEST_KEY` (`application.yml` maps it with `${PAYCONDUCTOR_DLQ_DIGEST_KEY:}`) |
| Required | Yes. kafka-pipeline does not start without a valid key. |
| Format | Standard base64 (RFC 4648) of raw key bytes. Whitespace before or after the value is ignored. Whitespace or line breaks inside it are invalid. |
| Minimum | 32 decoded bytes |
| Default | None in any committed file. The empty placeholder default is rejected at startup. |
| Generation | `openssl rand -base64 32`. `openssl rand -base64` wraps its output every 64 characters, so more than 48 bytes (for example `-base64 64`) gives a multi-line value, which is rejected. For a longer key, encode without wrapping: `openssl rand 64 \| openssl base64 -A` (`openssl rand` has no `-A`). |
| Source in deployed environments | The secret store, injected as the environment variable. Never committed. |
| Rotation | Replace the value and restart. The fingerprint in each log line identifies which key produced its digest. Keep retired keys in the secret store for as long as their log lines must stay verifiable. |

## Startup failures

The setting's name appears in the error. The value never does.

| Cause | Message (prefix: `payconductor.kafka.dlq-digest-key (env PAYCONDUCTOR_DLQ_DIGEST_KEY)`) |
|---|---|
| Missing or blank | `… is required: set it to the base64 encoding of at least 32 random bytes` |
| Not valid base64 | `… must be standard base64 (RFC 4648)` |
| Fewer than 32 decoded bytes | `… must decode to at least 32 bytes` |

The failure happens during application context refresh, before any listener container starts, so
no record is consumed and no offset is committed.

## Rollout

- Provision `PAYCONDUCTOR_DLQ_DIGEST_KEY` in every environment **before** deploying this change.
  Without it, kafka-pipeline fails on startup and restarts in a loop.
- **Residual risk**: Spring resolves `${…}` placeholders inside the substituted value. A value
  containing `${`, which can never be valid base64, fails in Spring's placeholder resolver, whose
  message quotes the value. Generate keys only with the commands in the Generation row.
