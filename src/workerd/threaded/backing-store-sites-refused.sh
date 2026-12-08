#!/bin/sh
# Runs backing-store-sites.awk on each case of backing-store-sites-refused.txt, in the directory
# DIR, and fails unless the script refuses each case for the reason the case names.
#
#   backing-store-sites-refused.sh SCRIPT CASES DIR
set -eu
script=$1
cases=$2
dir=$3/backing-store-sites-refused
rm -rf "$dir"
mkdir -p "$dir"
awk -v dir="$dir" '
  /^==== / {
    if (out != "") close(out)
    out = ""
    n++
    print substr($0, 6) > (dir "/reasons")
    printf "" > (dir "/" n ".files")
    close(dir "/" n ".files")
    next
  }
  n == 0 { next }
  /^---- / {
    if (out != "") close(out)
    name = substr($0, 6)
    missing = sub(/ \(missing\)$/, "", name)
    out = dir "/" n (name == "list" ? ".list" : "." name)
    if (name != "list") {
      print dir "/" n "." name "\t" name >> (dir "/" n ".files")
      close(dir "/" n ".files")
    }
    if (missing) out = ""
    else printf "" > out
    next
  }
  out != "" { print > out }
' "$cases"
names="NewBackingStore NewResizableBackingStore new_resizable"
names="$names ArrayBuffer::New SharedArrayBuffer::New"
n=0
while IFS= read -r reason; do
  n=$((n + 1))
  list=
  if [ -e "$dir/$n.list" ]; then list=$dir/$n.list; fi
  if awk -v names="$names" -v allowlist="$list" \
      -f "$script" "$dir/$n.files" > /dev/null 2> "$dir/$n.err"; then
    echo "backing-store-sites.awk accepted case $n ($reason)" >&2
    exit 1
  fi
  if ! grep -qF -- "$reason" "$dir/$n.err"; then
    echo "backing-store-sites.awk refused case $n, but not because of: $reason" >&2
    cat "$dir/$n.err" >&2
    exit 1
  fi
done < "$dir/reasons"
test "$n" -gt 0
rm -rf "$dir"
echo "// backing-store-sites.awk refused each of the $n cases for its reason"
