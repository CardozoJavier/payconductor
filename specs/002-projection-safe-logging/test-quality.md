# Test Quality: 002-projection-safe-logging
**Result**: resolved
**Base**: 59a7641dac0856f6af63022d4fc7dfd86bec2e88 | **Tool**: PIT 1.30.2 + pitest-junit5-plugin 1.2.3 + junit-platform-launcher 1.11.4
**Command**: `mvn -pl projection-service -am test-compile org.pitest:pitest-maven:1.30.2:mutationCoverage -DtargetClasses=io.payconductor.projection.domain.consumer.ConsumedRecordLogLine,io.payconductor.projection.domain.consumer.ConsumedRecordLogLine$*,io.payconductor.projection.infrastructure.consumer.PaymentEventConsumer,io.payconductor.projection.infrastructure.consumer.PaymentEventConsumer$* -DtargetTests=io.payconductor.projection.domain.consumer.ConsumedRecordLogLineTest,io.payconductor.projection.infrastructure.consumer.KafkaPostgresTestResource,io.payconductor.projection.infrastructure.consumer.LogCapture -DoutputFormats=XML -DfullMutationMatrix=true -DtimestampedReports=false -DreportsDirectory=/Users/javiercardozo/dev/projects/payconductor/.git/keel/002-projection-safe-logging/mut/3/projection-service/pit -DadditionalClasspathElements=/Users/javiercardozo/.m2/repository/org/pitest/pitest-junit5-plugin/1.2.3/pitest-junit5-plugin-1.2.3.jar,/Users/javiercardozo/.m2/repository/org/junit/platform/junit-platform-launcher/1.11.4/junit-platform-launcher-1.11.4.jar -DfailWhenNoMutations=false` | **Module args**: -pl projection-service -am (sibling SNAPSHOTs from ~/.m2: none; reactor build)
**Scope**: 2 classes in projection-service (ConsumedRecordLogLine, PaymentEventConsumer); changed lines only; tests: ConsumedRecordLogLineTest (KafkaPostgresTestResource and LogCapture are selected helpers that hold no tests); excluded tests: integration (by name): PaymentEventConsumerIT; not analyzed: none
**Summary**: 7 mutants (7 in scope); killed 4; coverage gaps 0; assertion gaps 0; triaged 3; excluded 0

## Gaps (in scope)

| Key | Location | Mutator | Status | Resolution |
|---|---|---|---|---|
| e310529 | PaymentEventConsumer:57 | NegateConditionalsMutator | NO_COVERAGE | triaged: not worth a test. It is tested outside the mutation scope: a targeted PIT run (MUT-1 evidence) shows all three `PaymentEventConsumerIT` methods kill it, because the swapped factories log values as `<null>` and tombstones as `-1` (FR-003, FR-004, SC-002). A unit test would drive the infrastructure adapter, which the constitution excludes. |
| 88632c3 | PaymentEventConsumer:58 | NullReturnValsMutator | NO_COVERAGE | triaged: not worth a test. It is tested outside the mutation scope: `PaymentEventConsumerIT#should_log_one_payload_free_coordinates_line_per_record_when_consuming_the_corpus` and `#should_commit_every_partition_to_its_end_and_stay_live_when_consuming_edge_records` kill it, because the tombstone's NPE nacks the record and stops the channel (FR-004, FR-007, US2 AS2, SC-003). A unit test would drive the infrastructure adapter, which the constitution excludes. |
| 00e2b09 | PaymentEventConsumer:61 | NullReturnValsMutator | NO_COVERAGE | triaged: not worth a test. It is tested outside the mutation scope: all three `PaymentEventConsumerIT` methods kill it, because every record with a value throws and stops the channel (FR-002, FR-007, SC-002, SC-003). A unit test would drive the infrastructure adapter, which the constitution excludes. |

Full triage reasons: `test-quality.triage.tsv`.

## Redundancy and overlap (not blocking)

- overlap: {`ConsumedRecordLogLineTest#should_label_topic_partition_offset_and_size_when_record_has_a_value`, `#should_log_size_zero_when_value_is_empty`, `#should_render_offset_and_size_exactly_when_they_are_at_their_maximum`}: 3 identical kills. action: none. Each test checks a distinct rule:
  - the exact labelled line (FR-002, FR-005);
  - `0` for an empty value (FR-004);
  - exact rendering at the type maximums (FR-003, large payloads).

  The scope's four record mutants simply can't tell them apart.

## Rounds

1. 2026-12-02: 3 gaps → 0 tests, 3 triaged (MUT-1). A targeted re-run on PaymentEventConsumer (round 2) and the final full run (round 3) classified clean.
