"""Run the four named component cases in fresh processes, retaining every log.

The command after -- must launch the existing test binary and accept KJ filters.
Use --expect-fail with one repetition for the old-rule control. No result from
an abnormal exit or an unselected case counts as an expected negative control.
"""
import argparse
import datetime
import hashlib
import json
import pathlib
import re
import subprocess
import sys
import time

parser = argparse.ArgumentParser()
parser.add_argument('--source', type=pathlib.Path, required=True)
parser.add_argument('--output', type=pathlib.Path, required=True)
parser.add_argument('--repeats', type=int, default=30)
parser.add_argument('--expect-fail', action='store_true')
parser.add_argument('command', nargs=argparse.REMAINDER)
args = parser.parse_args()
command = args.command[1:] if args.command[:1] == ['--'] else args.command
assert command and args.repeats > 0
assert not args.expect_fail or args.repeats == 1
args.output.mkdir(parents=True, exist_ok=False)
source = args.source.read_text()
listing = subprocess.run(command + ['--list'], capture_output=True, timeout=60)
(args.output / 'list.log').write_bytes(listing.stdout + listing.stderr)
assert listing.returncode == 0, 'test inventory failed'
inventory = re.sub(r'\x1b\[[0-?]*[ -/]*[@-~]', '', listing.stdout.decode())
names = [
    'backing-store retry records end with their scope and nested stores preserve the outer record',
    'a direct refusal leaves no request for later full collections or a settle',
    'a direct refusal leaves no request before the finish process-pressure collection',
    'young heap limit remains active after a direct allocator refusal',
]
cases = []
for name in names:
    matches = list(re.finditer(r'KJ_TEST\(\s*"' + re.escape(name) + r'"\)', source))
    assert len(matches) == 1, (name, len(matches))
    source_line = source.count('\n', 0, matches[0].start()) + 1
    listed = re.findall(re.escape(args.source.name) + r':(\d+): ' + re.escape(name), inventory)
    assert len(listed) == 1, (name, listed)
    line = int(listed[0])
    assert source_line <= line <= source_line + 1, (name, source_line, line)
    cases.append({'name': name, 'line': line, 'source_line': source_line})
report = {
    'started': datetime.datetime.now(datetime.timezone.utc).isoformat(),
    'source_sha256': hashlib.sha256(args.source.read_bytes()).hexdigest(),
    'command': command,
    'expected': 'one assertion failure per case' if args.expect_fail else 'one pass per case',
    'repeats': args.repeats,
    'cases': cases,
    'runs': [],
}
result_path = args.output / 'result.json'
result_path.write_text(json.dumps(report, indent=2) + '\n')
for repeat in range(1, args.repeats + 1):
    for index, case in enumerate(cases, 1):
        log = args.output / f'{repeat:02d}-{index}.log'
        call = command + [f'--filter={args.source.name}:{case["line"]}']
        start = time.monotonic()
        with log.open('xb') as output:
            try:
                process = subprocess.run(call, stdout=output, stderr=subprocess.STDOUT, timeout=60)
                code = process.returncode
            except subprocess.TimeoutExpired:
                code = 'timeout'
        text = re.sub(r'\x1b\[[0-?]*[ -/]*[@-~]', '', log.read_text(errors='replace'))
        passed = text.count('[ PASS ]')
        failed = text.count('[ FAIL ]')
        selected = text.count('[ TEST ]')
        identified = case['name'] in text
        if args.expect_fail:
            valid = code == 1 and selected == 1 and passed == 0 and failed == 1 and identified
        else:
            valid = code == 0 and selected == 1 and passed == 1 and failed == 0 and identified
        row = {'repeat': repeat, 'case': index, 'exit': code, 'pass': passed,
               'fail': failed, 'selected': selected, 'expected_result': valid,
               'elapsed_seconds': round(time.monotonic() - start, 3), 'log': log.name}
        report['runs'].append(row)
        result_path.write_text(json.dumps(report, indent=2) + '\n')
        print(json.dumps(row), flush=True)
        if not valid:
            sys.exit(1)
report['finished'] = datetime.datetime.now(datetime.timezone.utc).isoformat()
report['complete'] = True
result_path.write_text(json.dumps(report, indent=2) + '\n')
