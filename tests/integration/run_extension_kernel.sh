#!/usr/bin/env bash
set -euo pipefail
exec bash "$(dirname "$0")/run_batch_lookup_test.sh" "$@"
