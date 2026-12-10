# Real-time ML on Databricks: CI/CD starter

Copy this folder to the root of the GitHub repository your team ships from. It is the CI/CD half of Lab 4 and Lab 6 of the workshop (optional: Labs 0 to 5d don't need it).

| Path | Owner | Purpose |
|---|---|---|
| `databricks.yml` | Platform / DevOps | Bundle targets (dev, prod), variables, prod protections |
| `.github/workflows/features-pr.yml` | Platform / DevOps | Every PR: validate and plan only, as the planning service principal |
| `.github/workflows/features-deploy.yml` | Platform / DevOps | Merge to main: plan, deploy that plan, then train and serve the model, as the deploying service principal |
| `.github/scripts/check-plan.sh` | Platform / DevOps | Fails PRs that would drop materialized data |
| `.github/CODEOWNERS` | Platform / DevOps | Review routing |
| `resources/`, `src/` | Data science | Feature Views on the silver transactions table, their online materialization (table trigger), the train-and-serve job, and its code (written in the workshop) |

Data scientists ship to production by opening one pull request that changes `resources/` and `src/`.

## Prod prerequisites specific to the file-based feed

- `source_table` in the `prod` target must be a Delta table with **change data feed on** (`delta.enableChangeDataFeed = true`). The workshop's `ingestion/` bundle produces it (`transactions_silver`); a customer's own pipeline works too, as long as it has `customer_id`, `transaction_timestamp`, `transaction_amount`, `is_online` and `is_fraud`.
- Deploy `ingestion/` to prod separately (it isn't part of this bundle): the Feature Views and the training job only *read* the table.
- Unlike a Kafka `StreamSource` (real-time mode, ~200 ms), a Delta source refreshes the online store in continuous micro-batch (`streaming_mode: STREAMING_MODE_TYPE_MBM`), tens of seconds behind the SDP. If your CLI rejects MBM for a Delta source, the fallback is a table trigger (at most every 5 minutes, not continuous).

> [!CAUTION]
> **Tens of seconds is a property of this file + change data feed path, not of real-time ML on Databricks.** For production freshness, feed the Feature Views from a Kafka `StreamSource` ([p99 about 200 ms end to end](https://docs.databricks.com/aws/en/machine-learning/feature-store/feature-views/)).
