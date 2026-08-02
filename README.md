# Enterprise Master Data Platform

Reference implementation for the **Enterprise Data Standardization, Identity
Resolution and Master Data Platform** assignment. It runs end-to-end with only
Python 3 and also includes Databricks/Delta deployment assets.

## What the demo proves

`CRM`, `PORTAL`, and `EMPLOYER` records are ingested with audit metadata,
standardized to one canonical model, evaluated using configuration-driven DQ
rules, quarantined when necessary, resolved into identity clusters, and reduced
to attribute-level Golden Records. Every match and selected Golden attribute is
traceable to its source record.

## Quick start (local, no third-party packages)

```bash
python3 src/generate_synthetic_data.py
python3 src/mdm_pipeline.py --input data/input --output data/output --run-id demo-001
python3 -m unittest discover -s tests -v
```

Key outputs are written below `data/output/`:

| Output | Purpose |
|---|---|
| `bronze.csv` | Immutable input plus ingestion metadata |
| `canonical.csv` | Raw and normalized attributes |
| `dq_results.csv` | One result per record and rule |
| `quarantine.csv` | Critical DQ failures |
| `match_decisions.csv` | Pair scores and decisions |
| `customer_xref.csv` | Source-to-Golden mapping |
| `golden_records.csv` | Current enterprise customer records |
| `survivorship_lineage.csv` | Attribute-level winning source |
| `reconciliation.csv` | Counts and control checks |
| `pipeline_run.json` | Operational run status and metrics |

## Databricks deployment

1. Replace example storage paths in `config/sources.json`.
2. Run `sql/001_create_objects.sql` in the target catalog.
3. Set the bundle variables and deploy:

```bash
databricks bundle validate -t dev
databricks bundle deploy -t dev
databricks bundle run mdm_pipeline -t dev
```

`src/databricks_pipeline.py` contains the scalable Spark/Delta implementation
pattern: Auto Loader, schema rescue, Delta MERGE, metadata rules, candidate
blocking, pair scoring, and stage reconciliation.

## Matching policy

- Strong deterministic matches (same normalized email or phone) are accepted.
- Fuzzy candidates are created only inside blocking keys.
- Score >= 0.85 is `AUTO_MATCH`; 0.70-0.85 is `REVIEW`; lower is `NO_MATCH`.
- Critical DQ failures never enter automatic matching.
- Connected components form clusters; the demo uses union-find, while a very
  large deployment can use GraphFrames or an incremental cluster service.
- Thresholds are configuration, and production values must be calibrated on a
  labelled dataset with a precision-first objective.

## Safe restart

Runs are idempotent by `source_system + source_record_id + record_hash`.
Production writes use Delta MERGE and commit watermarks only after all dependent
stages succeed. Failed records remain in quarantine; failed runs retain audit
state and can be replayed with the same run window.

## Repository map

```text
config/                   Source, DQ, matching and survivorship metadata
data/input/               Generated source extracts
docs/                     Design and operational notes
resources/                Databricks workflow resource
sql/                      Delta table DDL
src/                      Local reference and Spark implementation
tests/                    Unit and end-to-end tests
databricks.yml            Databricks Asset Bundle entry point
```

