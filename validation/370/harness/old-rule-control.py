"""Temporarily restore only unconditional ordinary-store refusal recording.

Limits, allocation decisions and all test assertions stay unchanged. Preserve a
copy and both hashes; refuse to restore over any subsequent source edit.
"""
import argparse
import hashlib
import json
import pathlib

parser = argparse.ArgumentParser()
parser.add_argument('operation', choices=['apply', 'restore'])
parser.add_argument('source', type=pathlib.Path)
parser.add_argument('record', type=pathlib.Path)
args = parser.parse_args()
backup = args.record.with_suffix('.original')
digest = lambda value: hashlib.sha256(value).hexdigest()
if args.operation == 'apply':
    assert not args.record.exists() and not backup.exists()
    original = args.source.read_bytes()
    before = b'backingStoreRetries.size() == 0 ? RefusalRecord::NONE : RefusalRecord::RETRY'
    assert original.count(before) == 2
    changed = original.replace(before, b'RefusalRecord::RETRY')
    backup.write_bytes(original)
    record = {'original_sha256': digest(original), 'control_sha256': digest(changed),
              'replacement_count': 2, 'state': 'applied'}
    args.record.write_text(json.dumps(record, indent=2) + '\n')
    args.source.write_bytes(changed)
else:
    record = json.loads(args.record.read_text())
    assert digest(args.source.read_bytes()) == record['control_sha256']
    original = backup.read_bytes()
    assert digest(original) == record['original_sha256']
    args.source.write_bytes(original)
    record['state'] = 'restored'
    args.record.write_text(json.dumps(record, indent=2) + '\n')
print(json.dumps(record))
