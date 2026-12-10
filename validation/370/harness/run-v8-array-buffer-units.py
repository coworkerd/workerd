"""Run each V8 unit in its own process, as test/unittests/testcfg.py does."""
import argparse
import datetime
import json
from pathlib import Path
import subprocess

parser = argparse.ArgumentParser()
parser.add_argument('output', type=Path)
args = parser.parse_args()
args.output.mkdir(parents=True, exist_ok=False)
prefix = ['podman', 'exec', 'cow-b-370-kernel', 'timeout', '60s',
          '/work/370-harness/v8-unit-run.sh']
listing = subprocess.run(prefix + ['--gtest_list_tests'], capture_output=True, text=True, timeout=90)
(args.output / 'inventory.log').write_text(listing.stdout + listing.stderr)
assert listing.returncode == 0
tests = []
suite = None
for line in listing.stdout.splitlines():
    if not line.strip():
        continue
    name = line.split('#', 1)[0].strip()
    if not line.startswith(' ') and name.endswith('.'):
        suite = name
    elif line.startswith('  ') and suite:
        tests.append(suite + name)
assert len(tests) == 10, tests
assert 'ResizableArrayBufferPagesTest.BackingStoreRetryScopeExcludesAlwaysAllocate' in tests
report = {'started': datetime.datetime.now(datetime.timezone.utc).isoformat(),
          'protocol': 'one process per test; no runtime or assertion changes',
          'tests': tests, 'results': []}
out = args.output / 'result.json'
for index, name in enumerate(tests, 1):
    log = args.output / f'{index:02d}.log'
    command = prefix + [f'--gtest_filter={name}', '--gtest_print_time=0', '--gtest_random_seed=1']
    with log.open('xb') as stream:
        try:
            proc = subprocess.run(command, stdout=stream, stderr=subprocess.STDOUT, timeout=90)
            code = proc.returncode
        except subprocess.TimeoutExpired:
            code = 'timeout'
    text = log.read_text(errors='replace')
    valid = (code == 0 and text.count('[ RUN      ]') == 1
             and '[ RUN      ] ' + name in text and '[       OK ] ' + name in text
             and '[  FAILED  ]' not in text)
    row = {'test': name, 'exit': code, 'passed': valid, 'log': log.name}
    report['results'].append(row)
    out.write_text(json.dumps(report, indent=2) + '\n')
    print(json.dumps(row), flush=True)
    if not valid:
        raise SystemExit(1)
report['complete'] = True
report['finished'] = datetime.datetime.now(datetime.timezone.utc).isoformat()
out.write_text(json.dumps(report, indent=2) + '\n')
