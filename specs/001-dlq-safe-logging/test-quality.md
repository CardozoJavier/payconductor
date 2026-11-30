# Test Quality: 001-dlq-safe-logging
**Result**: resolved
**Base**: a0babeeede0cc0ae13b844d3cec0fc9ff87f3f7b | **Tool**: PIT 1.30.2 + pitest-junit5-plugin 1.2.3 + junit-platform-launcher 1.11.4
**Command**: `mvn -pl kafka-pipeline -am test-compile org.pitest:pitest-maven:1.30.2:mutationCoverage -DtargetClasses=io.payconductor.pipeline.domain.dlq.DlqLogEvent,io.payconductor.pipeline.domain.dlq.DlqLogEvent$*,io.payconductor.pipeline.domain.dlq.InvalidDigestKeyException,io.payconductor.pipeline.domain.dlq.InvalidDigestKeyException$*,io.payconductor.pipeline.domain.dlq.PayloadDigestException,io.payconductor.pipeline.domain.dlq.PayloadDigestException$*,io.payconductor.pipeline.domain.dlq.PayloadDigester,io.payconductor.pipeline.domain.dlq.PayloadDigester$*,io.payconductor.pipeline.infrastructure.config.DlqDigestConfig,io.payconductor.pipeline.infrastructure.config.DlqDigestConfig$*,io.payconductor.pipeline.infrastructure.dlq.DeadLetterQueueConsumer,io.payconductor.pipeline.infrastructure.dlq.DeadLetterQueueConsumer$* -DtargetTests=io.payconductor.pipeline.domain.dlq.DlqLogEventTest,io.payconductor.pipeline.domain.dlq.PayloadDigesterTest -DoutputFormats=XML -DfullMutationMatrix=true -DtimestampedReports=false -DreportsDirectory=/Users/javiercardozo/dev/projects/payconductor/.git/keel/001-dlq-safe-logging/mut/3/kafka-pipeline/pit -DadditionalClasspathElements=/Users/javiercardozo/.m2/repository/org/pitest/pitest-junit5-plugin/1.2.3/pitest-junit5-plugin-1.2.3.jar,/Users/javiercardozo/.m2/repository/org/junit/platform/junit-platform-launcher/1.11.4/junit-platform-launcher-1.11.4.jar -DfailWhenNoMutations=false` | **Module args**: -pl kafka-pipeline -am (sibling SNAPSHOTs from ~/.m2: none; reactor build)
**Scope**: 6 classes in kafka-pipeline (DlqLogEvent, InvalidDigestKeyException, PayloadDigestException, PayloadDigester, DlqDigestConfig, DeadLetterQueueConsumer); changed lines only; tests: DlqLogEventTest, PayloadDigesterTest; excluded tests: integration (by name): DigestKeyStartupFailureIT, AbstractKafkaPipelineIT, DeadLetterQueueConsumerIT, DeadLetterQueueConsumerFailureIT; not analyzed: kafka-pipeline/src/main/resources/application.yml
**Summary**: 32 mutants (32 in scope); killed 28; coverage gaps 0; assertion gaps 0; triaged 4; excluded 0

## Gaps (in scope)

| Key | Location | Mutator | Status | Resolution |
|---|---|---|---|---|
| 7aa15b3 | PayloadDigester:69 | VoidMethodCallMutator | SURVIVED | triaged: not worth a test (the zero-fill wipes a method-local decoded-key array that never escapes after SecretKeySpec copies it; observable only through doubles of JDK classes or heap inspection; no FR names it) |
| fd19bd7 | PayloadDigester:123 | VoidMethodCallMutator | SURVIVED | triaged: not worth a test (the zero-fill of the too-short decoded array right before the TOO_SHORT throw; reason, message, cause and output are identical on the mutant; observable only through doubles of JDK classes or heap inspection) |
| 19b20d3 | DlqDigestConfig:27 | NullReturnValsMutator | NO_COVERAGE | triaged: not worth a test (tested outside the mutation scope: killed by `DeadLetterQueueConsumerIT#should_log_one_payload_free_identity_event_per_record_when_consuming_the_dlq_corpus`, FR-004/FR-005/FR-006, per a targeted PIT run in MUT-1 evidence; a unit test of the @Bean would test framework wiring, which the constitution excludes) |
| 75fd503 | DeadLetterQueueConsumer:54 | VoidMethodCallMutator | NO_COVERAGE | triaged: not worth a test (tested outside the mutation scope: killed by `DeadLetterQueueConsumerIT#should_log_one_payload_free_identity_event_per_record_when_consuming_the_dlq_corpus`, FR-013/SC-003, per a targeted PIT run in MUT-1 evidence; a unit test would drive an infrastructure adapter, which the constitution excludes) |

Full triage reasons: `test-quality.triage.tsv`.

## Redundancy and overlap (not blocking)

The scope is small (32 mutants), so most tests' kills are covered by the union of the others. Each
test below checks a distinct behaviour named in the spec or research R7 and R8, so none is merged.

- redundant (kills ⊂ the union of other tests' kills):
  - `DlqLogEventTest`:
    - `#should_carry_every_field_as_a_string_in_contract_order_when_record_has_key_and_value`
    - `#should_keep_exactly_seven_pairs_and_the_real_digest_when_key_forges_pairs`
    - `#should_keep_exactly_seven_pairs_when_forging_key_carries_its_own_backslashes`
    - `#should_log_zero_size_and_hmac_of_zero_bytes_when_value_is_empty`
    - `#should_mark_key_absent_when_record_key_is_null`
    - `#should_mark_size_and_digest_null_when_value_is_a_tombstone`
    - `#should_reject_modification_when_fields_are_mutated`
    - `#should_render_prefix_and_seven_pairs_with_quoted_key_when_formatting_message`
    - `#should_render_the_markers_when_key_and_value_are_null`
    - `#should_report_byte_length_not_character_count_when_value_is_multibyte_utf8`
  - `PayloadDigesterTest`:
    - `#should_give_identical_digests_when_bytes_are_identical`
    - `#should_give_same_fingerprint_when_two_instances_share_a_key`
    - `#should_give_the_bare_key_fingerprint_when_key_has_surrounding_whitespace`
    - `#should_reject_key_as_missing_when_it_is_null_or_blank`
    - `#should_reject_key_as_not_base64_when_the_strict_decoder_refuses_it`
    - `#should_reject_key_as_too_short_when_it_decodes_to_31_bytes`
    - `#should_reject_value_when_it_is_null`
  - action: none. Each pins a separate FR, edge case or pinning rule.
- overlap, identical kills; action: none for every set, because each test uses different inputs or a different escape class:
  - 13 kills, `DlqLogEventTest`, escape classes:
    - `#should_double_the_backslash_when_key_contains_a_backslash`
    - `#should_escape_each_utf16_unit_when_format_code_point_is_supplementary`
    - `#should_pass_key_unchanged_when_it_holds_spaces_letters_and_supplementary_symbols`
    - `#should_pass_key_unchanged_when_it_is_a_uuid`
    - `#should_prefix_a_backslash_when_key_contains_a_double_quote`
    - `#should_write_six_character_unicode_escape_when_key_contains_less_than`
    - `#should_write_unicode_escapes_when_key_contains_line_and_paragraph_separators`
    - `#should_write_unicode_escapes_when_key_contains_lone_surrogates`
  - 20 kills, `DlqLogEventTest`, the two research R7 pinning tests:
    - `#should_not_render_as_the_absent_marker_when_key_is_literally_the_absent_marker`
    - `#should_produce_no_line_break_and_no_raw_control_when_key_holds_breaks_and_controls`
  - 11 kills, `DlqLogEventTest`, control and format escapes:
    - `#should_write_unicode_escapes_when_key_contains_c0_c1_and_delete_controls`
    - `#should_write_unicode_escapes_when_key_contains_format_characters`
  - 8 kills, `PayloadDigesterTest`, the edge-case inputs in the spec:
    - `#should_equal_independent_hmac_when_value_is_empty`
    - `#should_equal_independent_hmac_when_value_is_not_utf8`
    - `#should_equal_independent_hmac_when_value_is_one_mebibyte`
  - 8 kills, `PayloadDigesterTest`, FR-005 and US2 AS2:
    - `#should_equal_independent_sha256_prefix_when_computing_key_fingerprint`
    - `#should_give_different_fingerprints_when_keys_differ`
  - 7 kills, `PayloadDigesterTest`, the two published vectors:
    - `#should_match_rfc4231_published_output_when_digesting_test_case_6`
    - `#should_match_rfc4231_published_output_when_digesting_test_case_7`

## Rounds

1. 2026-11-27: full run, 32 mutants, 4 gaps → 0 tests, 4 triaged (MUT-1).
2. 2026-11-27: targeted re-run on PayloadDigester, DlqDigestConfig and DeadLetterQueueConsumer (15 mutants): 0 blocking gaps (4 triaged).
3. 2026-11-27: final full run (32 mutants): 0 blocking gaps (keel-classify exit 0).

## Re-mutation at finish

REV-1 changed production code after the test-quality commit (`5a268ed`). It replaced the
`@KafkaListener` method with a plain `MessageListener`, registered by the new `DlqListenerConfig`,
so finish re-mutated the changed classes.

**Classes**: `DlqListenerConfig` (including `DlqListenerConfig$RecordListenerEndpoint`) and
`DeadLetterQueueConsumer`. The run used the same tool, command shape and test selection as above
(unit tests only; ITs excluded by name).

**Summary** (targeted re-run after FIN-1): 15 mutants (15 in scope); killed 0; coverage gaps 0; assertion gaps 0; triaged 15; excluded 0

**Summary** (final full run, all 7 changed classes): 46 mutants (46 in scope); killed 28; coverage gaps 0; assertion gaps 0; triaged 18; excluded 0

| Gaps | Resolution |
|---|---|
| 15 NO_COVERAGE, in `DlqListenerConfig`, its endpoint and `DeadLetterQueueConsumer.onMessage` | FIN-1 (`37ed7cc`). All 15 are triaged; no unit test covers these infrastructure classes by design (constitution: unit tests cover domain logic only). |

FIN-1 backed the triage with a PIT run that used the ITs as target tests.
- **Killed by `DeadLetterQueueConsumerIT`**: 9 of the 15 mutants.
- **Equivalent**: 5, confirmed against the spring-kafka 3.3.2 sources: `getGroup`,
  `getTopicPartitionsToAssign`, `getClientIdPrefix`, `isSplitIterables`, `toString`.
- **Not worth a test**: 1, `getAutoStartup` forced to `TRUE`. It only differs under
  `spring.kafka.listener.auto-startup=false`, which nothing sets.

Per-mutant results: `.git/keel/001-dlq-safe-logging/mut/fin-2/it-targeted-mutations.tsv`.

MUT-1's triage row `75fd503` (`DeadLetterQueueConsumer:54`) no longer matches a mutant, because
REV-1 removed that line. Its successor `e14f2ba` (`DeadLetterQueueConsumer:51 onMessage`) is
triaged with the same reason.

**Rounds**:
1. 2026-11-27: first targeted run (`fin-1`) hit a keel-mutate check-3 false positive (tool failure). keel was fixed.
2. 2026-11-27: targeted run (`fin-2`) found 15 gaps → 0 tests, 15 triaged (FIN-1).
3. 2026-11-27: targeted re-run (`fin-3`) found 0 blocking gaps.
4. 2026-11-27: final full run (`fin-4`) found 0 blocking gaps (keel-classify exit 0).
