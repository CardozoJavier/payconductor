# Feature Specification: External API Checks

**Feature Branch**: `003-checkly-api-checks`  
**Created**: 2026-12-18  
**Status**: Implemented (2026-12-18), health check only  
**Base**: 59a7641dac0856f6af63022d4fc7dfd86bec2e88 (main)

**Intent**: Check PayConductor's public HTTP endpoints from outside the network, with the checks
kept as code in this repository.

## User Scenarios & Testing

### User Story 1 - payment-service health is checked from outside (Priority: P1)

An engineer runs one command and learns whether payment-service answers on its public URL.

**Acceptance Scenarios**:

1. **Given** payment-service is up at a public URL, **When** the checks run against that URL,
   **Then** the health check passes.
2. **Given** payment-service doesn't answer 200 with `status` `UP`, **When** the checks run,
   **Then** the health check fails and the command exits with a non-zero code.

## Requirements

- **FR-001**: The health check MUST call `GET /actuator/health` and require status 200 and `status`
  `UP`.
- **FR-002**: The base URL MUST come from `PAYMENT_SERVICE_URL` at run time. No committed file
  carries a host.
- **FR-003**: Credentials MUST come from the environment or the git-ignored `.env`. No committed
  file carries a value.
- **FR-004**: The Checkly CLI version MUST be pinned.
- **FR-005**: The Maven build MUST NOT depend on Node.js or on the checks.

### Non-Goals

- Checks for `POST /api/v1/payments` and its idempotency. Payment storage isn't implemented, so the
  endpoint answers 500.
- Scheduled monitors (`checkly deploy`), which need a stable public URL.
- A GitHub Actions workflow.

## Success Criteria

- **SC-001**: `npx checkly test -e PAYMENT_SERVICE_URL=<url>` passes against a running
  payment-service.
- **SC-002**: `mvn clean install` passes with no change to any module.

## Change Classification *(keel, mandatory)*

| Criterion | Answer | Reason |
|---|---|---|
| Touches an external contract (API, webhook, schema)? | no | The check only reads an existing endpoint. |
| Changes persisted data or its structure? | no | Nothing is stored. |
| Easy to reverse? | yes | The change only adds files at the repository root, plus a README section and ignore rules. |

**Qualifies as small**: yes
