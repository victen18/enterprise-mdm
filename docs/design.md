# Design and production considerations

## Architecture

```mermaid
flowchart TB
  S["CSV, JSON, DB, API, events"] --> I["ADF / Auto Loader"]
  I --> B["Bronze: immutable"]
  B --> C["Canonical standardization"]
  C --> D{"Metadata DQ"}
  D -->|valid| M["Identity resolution"]
  D -->|critical failure| Q["Quarantine"]
  M --> G["Golden + Xref + evidence"]
  G --> O["SQL, API, CDF, BI"]
```

Control tables drive sources, mappings, DQ predicates, matching thresholds and
survivorship. Unity Catalog provides access control, discovery and technical
lineage. Business lineage is persisted because a catalog alone cannot explain
why two people were merged or why one source won an attribute.

## Canonical and traceability model

```text
source record -> Bronze -> canonical -> DQ result -> match decision
              -> cluster -> attribute survivor -> Golden version
```

`customer_xref` is the durable source-to-master bridge. Match decisions store
component scores and rule versions. Attribute lineage stores the selected value,
winning canonical record, source, rule and time. Golden data is versioned using
effective dates and `is_current`; hard deletes are avoided.

## Assumptions

- Customer is the first mastered domain; the framework generalizes to employer.
- Source keys are stable only within their source system.
- Email and phone are strong but not universally unique identifiers.
- Consent is not synthesized; in production, the most restrictive consent wins.
- Manual-review decisions are authoritative overrides and are never silently
  replaced by a later automated run.

## Identity resolution

Candidate generation uses several blocking passes instead of an all-pairs join.
Exact email/phone matches are deterministic. Fuzzy scores combine email, phone,
name, DOB and address. Auto-match thresholds favor precision because a false
merge can expose one person's data to another. Borderline pairs enter a review
queue. Thresholds are calibrated using labelled truth data, precision/recall,
and segment-specific false-positive analysis.

Accepted pair edges form connected components. At tens of millions of rows,
only new or changed records are scored against persisted block indexes. Affected
clusters are recomputed; unrelated clusters remain untouched.

## Reliability

- Auto Loader checkpoints handle file discovery; file checksums provide a
  business-level duplicate guard.
- Database sources use a high-watermark or CDC position stored only after a
  successful dependent transaction.
- Delta MERGE makes replay safe; unchanged hashes cause no update.
- Critical failures go to quarantine with rule evidence and original payload.
- Each stage records counts under one run ID. Reconciliation exceptions fail the
  run before publishing downstream changes.
- Retries use exponential backoff for transient failures; data errors are not
  repeatedly retried.

## Security and privacy

Managed identities and Key Vault replace embedded credentials. Unity Catalog
grants least privilege by environment. Email, phone and DOB are masked for
non-privileged users; deterministic tokens can be used in restricted matching
jobs. Production PII is excluded from development. Audit logs, retention,
deletion/correction handling and regional controls are mandatory.

## Performance and cost

Bronze is partitioned by ingestion date, not high-cardinality customer ID.
Canonical match keys are materialized. Small reference sets are broadcast.
Photon job clusters autoscale with limits and terminate after use. Delta tables
are compacted and clustered around common lookup/block keys. Python UDFs are
avoided. Expensive fuzzy matching is asynchronous for ambiguous streaming data.

## Batch and streaming

Batch uses Auto Loader `availableNow`; streams use Event Hubs/Kafka and Structured
Streaming. Both enter the same canonical contract. The real-time fast path uses
high-confidence deterministic matching. Scheduled fuzzy processing supplies the
accuracy path. Golden changes are emitted through Delta Change Data Feed.

## Trade-offs and future work

- The local demo uses `difflib`; production uses Spark-native similarity or an
  approved probabilistic library trained/calibrated on labelled pairs.
- Union-find is excellent for the demonstration; GraphFrames or an incremental
  cluster service is appropriate for large distributed graphs.
- Rules as SQL expressions are flexible but require validation and restricted
  authoring. A typed rule DSL is safer at enterprise scale.
- Future additions: stewardship UI, merge/unmerge workflow, REST API, contract
  registry, ML-assisted scores, drift dashboard and consent orchestration.

