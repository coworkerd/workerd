#!/usr/bin/env bash
# Test-only archive-runner entry point. No production flags or sources change.
set -euo pipefail
cd "$(dirname "$0")/.."
uname -sm
git rev-parse HEAD HEAD^{tree}
bazel test --config=release --local_test_jobs=1 --runs_per_test=20 \
  --cache_test_results=no --test_output=all \
  --test_arg=--filter=threaded-server-test.c++:4280-4534 \
  //src/workerd/threaded:threaded-server-test@
