# Operations runbook

## Normal run

Confirm all tasks succeed and all reconciliation checks return `PASS`. Review
volume, quarantine rate, auto-match rate, review queue, duration and cost.

## Failure handling

1. Find `run_id` in `mdm_audit.pipeline_run`.
2. If infrastructure/transient, retry from the failed task; checkpoints and
   MERGE make replay idempotent.
3. If schema drift, inspect `_rescued_data`, approve the contract change, update
   mapping metadata, then replay the same window.
4. If DQ spike, stop publication, compare rule/source distributions, and contact
   the source owner. Never weaken a rule solely to make the run green.
5. If reconciliation fails, compare run-level keys at the first mismatched stage.
6. For a bad match, freeze the cluster, record an unmerge override, rebuild only
   the affected component, and republish corrections.

## Alerts

| Condition | Severity |
|---|---|
| Failed after retries or reconciliation mismatch | Critical |
| Missing source beyond SLA or quarantine > 5% | High |
| Volume deviation > 30% or match-distribution drift | Warning |

