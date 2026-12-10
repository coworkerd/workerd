"""Install/restore a local-only test target after the normal native build.

Usage: python3 install-v8-unit-harness.py install|restore EXTERNAL_ROOT TARGET_FILE
EXTERNAL_ROOT is Bazel's output_base/external directory. The target compiles the
committed V8 test source and its upstream support files against the same libraries.
The Google Test copy only supplies the source-root paths used by V8's forwarding
headers; implementation objects come from the existing pinned Bazel dependency.
"""
import hashlib
import json
import pathlib
import shutil
import sys

operation, external_name, target_name = sys.argv[1:]
external = pathlib.Path(external_name)
root = (external / '+v8_archive+v8').resolve()
build = root / 'BUILD.bazel'
saved = root / 'BUILD.bazel.coworkerd-unit-original'
copied = root / 'third_party/googletest/src'
if operation == 'install':
    assert not saved.exists(), 'harness already installed'
    assert not copied.exists(), 'existing Google Test source must not be overwritten'
    shutil.copyfile(build, saved)
    google = (external / 'googletest+').resolve()
    for subdir in ('googletest/include', 'googlemock/include'):
        shutil.copytree(google / subdir, copied / subdir)
    with build.open('a') as out:
        out.write('\n' + pathlib.Path(target_name).read_text())
elif operation == 'restore':
    assert saved.exists(), 'harness is not installed'
    shutil.copyfile(saved, build)
    saved.unlink()
    shutil.rmtree(copied)
else:
    raise ValueError(operation)
print(json.dumps({
    'operation': operation,
    'v8_build_sha256': hashlib.sha256(build.read_bytes()).hexdigest(),
    'unit_source_sha256': hashlib.sha256(
        (root / 'test/unittests/api/v8-array-buffer-unittest.cc').read_bytes()
    ).hexdigest(),
}))
