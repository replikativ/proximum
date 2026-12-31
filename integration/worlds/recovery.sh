#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."
base=$(mktemp -d)
trap 'rm -rf -- "$base"' EXIT
for phase in sealed installed retained; do
  mkdir "$base/$phase"
  code=0
  clojure -Srepro -M:worlds -m proximum.world-recovery author "$phase" "$base/$phase" || code=$?
  if [[ $code != 17 ]]; then
    echo "Expected an intentional halt at $phase, received $code" >&2
    exit 1
  fi
  clojure -Srepro -M:worlds -m proximum.world-recovery recover "$phase" "$base/$phase"
done
