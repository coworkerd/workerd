# Scoped backing-store refusal validation

The focused Linux ARM64 checks for kernel PR #79 pass at
`c36cc9b51983e2ece57a4f88bdf6bddcce651267`, tree
`710152a3e3ce5aa99b4c9324ee615f837541b1e2`, based on
`b57da9c7ba72c2d35e4d15bbf782f6bd5d5bf2f0`.
These results cover that candidate alone. They do not constitute the combined
four-PR gate or a release archive validation.

| Check | Result |
| --- | --- |
| Complete `threaded-server-test`, default | 247/247, exit 0, 49.667 s including launch |
| Complete `threaded-server-test`, all autogates | 247/247, exit 0, 49.652 s including launch |
| Complete `memory-count-test` | 8/8, exit 0 |
| All units in the patched V8 ArrayBuffer unit file | 10/10, separate process for each case |
| Four lifetime cases, initial execution | 4/4 |
| Four lifetime cases, 30 further executions each | 120/120, separate processes, no retries |
| Same four cases with unconditional ordinary refusal recording | Four expected assertion failures, exit 1 each |
| Candidate restored after control | Clean source; rebuilt binary identical to the original |

The native suites ran serially under a four-CPU quota and a 10 GiB memory
limit, without a resident Bazel JVM. The existing archive script's 300-second
large-test deadline was retained. No case filter or assertion change was used
for either complete threaded suite. Forked child cases also print PASS lines;
the final KJ summary, rather than the total number of PASS lines, gives the
target's case count. The runtime recorded zero OOM kills.

## Cases and old-rule control

1. `backing-store retry records end with their scope and nested stores preserve the outer record`
2. `a direct refusal leaves no request for later full collections or a settle`
3. `a direct refusal leaves no request before the finish process-pressure collection`
4. `young heap limit remains active after a direct allocator refusal`

`old-rule-mutation.patch` changes only the ordinary allocator's choice to record
a refusal outside a retry scope. Allocation limits, decisions, V8 changes and
test assertions are unchanged. Each case selects exactly one test and fails
with a nonzero `refusedSize` where zero is required: 524288 bytes in case 1,
12582912 in cases 2 and 3, and 33554432 in case 4. These are component tests,
not a claim of a Worker-accessible trigger. The control is not a production
commit.

The control source and binary hashes, source restoration record, command,
exit and log for every execution are retained under `logs/`. The restoration
rebuild reproduced SHA-256
`91ecbc22fb0276bf4945d06080922dfd54d999adf7303a6aff61bb255e164f5a`
for `threaded-server-test_binary`. The control binary differs:
`3292afe052d124d469dcbe01536ab537d231554fd8f9645d6826e5270aa6cf54`.

## V8 test harness

V8 is pinned to 15.9.128.39. The source hashes in `candidate-source.json`
match the patched files actually used by Bazel. The local test target in
`harness/v8-array-buffer-unit.BUILD` compiles the committed ArrayBuffer unit file
with upstream test support and the same built V8 libraries. The installer
supplies the Google Test header paths used by V8's forwarding headers. It does
not edit runtime code or assertions. Its changes to the realized dependency's
BUILD file and copied headers were restored after building the launcher.

The unit protocol follows `test/unittests/testcfg.py`: one `--gtest_filter`
per process. The new `BackingStoreRetryScopeExcludesAlwaysAllocate` case covers
immediate success, successful retry, nested scopes, complete refusal, and the
one-attempt `always_allocate` path with no enter/leave callbacks. Existing
resizable and WebAssembly page tests pass in the same file.

The V8 unit binary SHA-256 is
`1308a099b1cbc94dd4f4f2eadc7f27419cb5c8a7ec53811062d95d2fa545a4b4`.
The memory-count binary is
`5cdd3a4c5c18d87f33a3aba6352c4c674c61cca380e7571dce3f9a2e42fafc60`.

## Retained failed and interrupted invocations

- The first toolchain image build rejected the unsupported `--cpus` option,
  exit 125. The corrected CPU quota/period build succeeded.
- The first native build was interrupted during dependency analysis, exit 8,
  while checking build configuration. No test ran. The replacement build with
  `--config=release --nostamp` succeeded.
- The first direct V8 invocation incorrectly put all ten units in one process.
  The first unit passed and the second stopped with SIGTRAP, exit 133, before
  the new unit. V8 explicitly disallows a second test-platform initialization
  in a process. The corrected per-case invocations used the same binary and
  all ten passed. The original invocation remains failed.
- The debugger attempt produced no stack because of an SVE/SSVE register-length
  error. No stack-based conclusion is claimed.
- Bazel shutdown returned 36 after its exited JVM remained a zombie under the
  container's PID 1; the wrapper returned 1. Restarting the test runtime cleared
  it before the complete suite. Subsequent builds used batch mode. No test
  result is attributed to the failed shutdown.

All these records remain separate from successful replacements. No timeout,
memory assertion, allocation rule or required case was relaxed to obtain a pass.
The test container's memory limit was raised to accommodate the existing
multi-GiB native fixtures, before either complete suite started.

## Verification and reproduction

Run `python3 validation/370/verify.py` from this branch. It verifies the complete
published file inventory and SHA-256 values, final suite counts, every selected
case and its exit, V8 per-case results, expected failures and restoration hashes.
The original execution receipts include commands and timing. Harness scripts
are supplied under `harness/`; launch paths in those scripts are local runtime
configuration, not source requirements.

For a fresh Linux ARM64 build of the candidate, use Bazel 9.3.3 with the
repository-pinned toolchain and `--config=release --nostamp`, building
`//src/workerd/threaded:threaded-server-test@` and
`//src/workerd/threaded:memory-count-test@`. Generate Bazel launchers with
`bazel run --script_path=...`, stop Bazel before large tests, and run the complete
threaded launcher once without `WORKERD_ALL_AUTOGATES` and once with it set to
`1`. The lifetime runner inventories the actual binary before selecting each
case. Install the local V8 unit target only in the realized dependency, build
its launcher, and run its ten units separately. Preserve and restore the
original source around the two-line old-rule control.
