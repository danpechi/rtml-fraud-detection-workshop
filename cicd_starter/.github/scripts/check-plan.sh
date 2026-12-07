#!/usr/bin/env bash
# Fails a pull request whose plan would drop and recompute materialized data.
# Written for the RTML workshop; the Databricks docs describe the approach but don't ship a script.
set -euo pipefail
bad=$(jq -r '.plan | to_entries[] | select(.value.action == "recreate" or .value.action == "delete") | .key' "$1")
if [ -n "$bad" ]; then
  echo "Plan would drop and recompute materialized data for:"
  echo "$bad"
  echo "If this is intended, remove prevent_destroy for it in its own PR first."
  exit 1
fi
echo "Plan check passed: no recreates or deletes."
