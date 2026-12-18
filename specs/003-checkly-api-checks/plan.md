# Implementation Plan: External API Checks

**Branch**: `003-checkly-api-checks` | **Date**: 2026-12-18 | **Spec**: [spec.md](spec.md)

## Summary

A small npm project at the repository root holds the Checkly configuration and one API check. Maven
doesn't know about it.

## Technical Context

**Language/Version**: TypeScript, loaded by the Checkly CLI, on Node.js 22.13 or later  
**Primary Dependencies**: `checkly` 10.13.0, pinned  
**Storage**: N/A  
**Testing**: `npx checkly test` against a running payment-service  
**Constraints**: Checkly runs the checks from its cloud, so the service needs a public URL

## Constitution Check

- **V. No Sensitive Data in Logs**: credentials stay in `.env`. The documented local run hides the
  health details and the other actuator endpoints, because a tunnel publishes them without
  authentication.
- **VI. Hexagonal Boundaries**: no Java code changes.
- **Plan review**: justified deviation. The change spans several files, which calls for a review
  before implementation, but it is additive and isolated from the Maven modules, with no persisted
  state and no external contract. It was reviewed after implementation, before the first commit.

## Design Decision

- **Checks at the repository root**: they cover the platform's public endpoints, not one module.
- **`{{PAYMENT_SERVICE_URL}}` instead of `process.env`**: Checkly resolves it when the check runs,
  so the same check works with `checkly test -e` and, once deployed, with an account variable. The
  cost is that a missing variable fails at run time, not when the project is parsed.
- **No retries**: a failure shows on the first attempt, in `checkly test` (`cli.retries`) and in a
  deployed check (`checks.retryStrategy`).

## Project Structure

```text
package.json, package-lock.json   # pinned Checkly CLI
checkly.config.ts                 # project, location and tags
__checks__/health.check.ts        # FR-001
README.md                         # "External checks"
```
