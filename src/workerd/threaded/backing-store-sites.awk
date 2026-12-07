# Finds, in source files, each call of a function through which code makes an ArrayBuffer
# backing store, and compares the calls with a list of the allowed ones.
#
#   awk -v names="NewBackingStore ..." [-v allowlist=FILE] -f backing-store-sites.awk FILES
#
# FILES holds one source file per line: its path, or its path, a tab and the name to print for
# it. A call is printed as "name text": its text runs from the start of the qualified function
# name to the closing parenthesis, or is the qualified name alone where no parenthesis follows,
# with comments and string and character literals removed and no whitespace (a space stays only
# between two words), cut at 200 characters. So a call in another form (other arguments) is
# another call, while moving or reformatting one changes nothing.
#
# Without `allowlist` the calls are printed, one per line. With it they are compared with the
# lines of that file (blank lines and lines starting with # aside), each line one call, a call
# made twice listed twice; on a difference the script fails and names it, otherwise it prints the
# calls as C++ string literals for a test to include. It fails too on a file it cannot read, on
# no files, and on a file it may have misread: one that ends inside a comment or a literal, or a
# C or C++ string literal that ends its line without a backslash.
BEGIN {
  FS = "\t"
  MAX = 200
  n = split(names, name, " ")
  if (n == 0) fail("no names (-v names=...)")
  pattern = name[1]
  for (i = 2; i <= n; i++) pattern = pattern "|" name[i]
}
{
  sub(/\r$/, "")
  if ($0 == "") next
  files++
  if (mentions($1)) scan($1, NF >= 2 ? $2 : $1)
}
END {
  if (failed) exit 1
  if (files == 0) fail("no source files")
  if (allowlist == "") {
    for (k = 1; k <= calls; k++) print call[k]
    exit 0
  }
  while ((status = (getline line < allowlist)) > 0) {
    sub(/\r$/, "", line)
    sub(/^[ \t]+/, "", line)
    sub(/[ \t]+$/, "", line)
    if (line == "" || line ~ /^#/) continue
    if (line !~ /^[^ ]+ [^ ]/) fail("not a call: " line)
    listed[line]++
  }
  if (status < 0) fail("cannot read " allowlist)
  for (key in found) {
    if (!(key in listed)) differ("not in the list: " key)
    else if (listed[key] != found[key]) differ(found[key] " found, " listed[key] " listed: " key)
  }
  for (key in listed) if (!(key in found)) differ("listed, not found: " key)
  if (differs) {
    print "Each call that makes an ArrayBuffer backing store must be listed in " allowlist "," > "/dev/stderr"
    print "under where its memory comes from and how the isolate's memory limit sees it." > "/dev/stderr"
    exit 1
  }
  for (k = 1; k <= calls; k++) {
    text = call[k]
    gsub(/\\/, "\\\\", text)
    gsub(/"/, "\\\"", text)
    print "\"" text "\","
  }
}
function fail(message) {
  print "backing-store-sites.awk: " message > "/dev/stderr"
  failed = 1
  exit 1
}
function differ(message) {
  print "backing-store-sites.awk: " message > "/dev/stderr"
  differs = 1
}
# Whether a line of the file has one of the names anywhere (comments and literals included).
function mentions(path,   line, status, any) {
  any = 0
  while ((status = (getline line < path)) > 0) if (!any && line ~ pattern) any = 1
  if (status < 0) fail("cannot read " path)
  close(path)
  return any
}
function scan(path, shown,   line, status, lineNumber, code, i, p, at, rest) {
  rust = path ~ /\.rs$/
  mode = ""
  depth = 0
  code = ""
  lineNumber = 0
  while ((status = (getline line < path)) > 0) {
    lineNumber++
    sub(/\r$/, "", line)
    code = code strip(line) "\n"
    if (!rust && mode == "string" && line !~ /\\$/) {
      fail(shown ":" lineNumber ": a string literal does not end on its line")
    }
    if (mode == "line comment" && line !~ /\\$/) mode = ""
  }
  if (status < 0) fail("cannot read " path)
  close(path)
  if (mode != "") fail(shown " ends inside a " mode)
  for (i = 1; i <= n; i++) {
    at = 0
    rest = code
    while ((p = index(rest, name[i])) > 0) {
      at += p
      if (!word(code, at - 1) && !word(code, at + length(name[i]))) record(shown, code, at, name[i])
      rest = substr(rest, p + length(name[i]))
      at += length(name[i]) - 1
    }
  }
}
function word(s, p) {
  return p >= 1 && substr(s, p, 1) ~ /[A-Za-z0-9_]/
}
# Records the call whose function name starts at `at` in `code`.
function record(shown, code, at, fn,   start, end, q, c, open, text) {
  start = at
  while (start > 1 && substr(code, start - 1, 1) ~ /[A-Za-z0-9_:]/) start--
  end = at + length(fn) - 1
  q = end + 1
  while (substr(code, q, 1) ~ /[ \t\n\\]/) q++
  if (substr(code, q, 1) == "(") {
    open = 0
    for (end = q; end <= length(code); end++) {
      c = substr(code, end, 1)
      if (c == "(") open++
      else if (c == ")" && --open == 0) break
      if (end - start > 4 * MAX) break
    }
  }
  text = squeeze(substr(code, start, end - start + 1))
  if (length(text) > MAX) text = substr(text, 1, MAX) "..."
  calls++
  call[calls] = shown " " text
  found[shown " " text]++
}
# `s` without whitespace and line continuations, but for one space between two words.
function squeeze(s,   out) {
  out = ""
  while (match(s, /[ \t\n\f\v\\]+/)) {
    out = out substr(s, 1, RSTART - 1)
    s = substr(s, RSTART + RLENGTH)
    if (out ~ /[A-Za-z0-9_]$/ && s ~ /^[A-Za-z0-9_]/) out = out " "
  }
  return out s
}
function identifier(s, p) {
  return p >= 1 && substr(s, p, 1) ~ /[A-Za-z0-9_]/
}
# The line without comments and literals, each replaced by a space. `mode` carries a comment or
# a literal that goes on past the end of the line; `depth` counts nested Rust block comments.
function strip(s,   out, i, c, j, rest, delimiter) {
  out = ""
  i = 1
  if (mode == "line comment") return ""
  while (i <= length(s)) {
    if (mode == "comment") {
      rest = substr(s, i)
      j = index(rest, "*/")
      if (rust && index(rest, "/*") > 0 && (j == 0 || index(rest, "/*") < j)) {
        depth++
        i += index(rest, "/*") + 1
        continue
      }
      if (j == 0) return out
      i += j + 1
      if (--depth == 0) {
        mode = ""
        out = out " "
      }
      continue
    }
    if (mode == "raw string") {
      j = index(substr(s, i), rawEnd)
      if (j == 0) return out
      i += j - 1 + length(rawEnd)
      mode = ""
      out = out " "
      continue
    }
    c = substr(s, i, 1)
    if (mode == "string") {
      if (c == "\\") i++
      else if (c == "\"") {
        mode = ""
        out = out " "
      }
      i++
      continue
    }
    if (substr(s, i, 2) == "/*") {
      mode = "comment"
      depth = 1
      i += 2
      continue
    }
    if (substr(s, i, 2) == "//") {
      if (!rust && s ~ /\\$/) mode = "line comment"
      return out
    }
    if (rust && c == "r" && (!identifier(s, i - 1) ||
        (substr(s, i - 1, 1) ~ /[bc]/ && !identifier(s, i - 2)))) {
      rest = substr(s, i + 1)
      if (match(rest, /^#*"/)) {
        mode = "raw string"
        rawEnd = "\"" substr(rest, 1, RLENGTH - 1)
        i += 1 + RLENGTH
        continue
      }
    }
    if (!rust && c == "\"" && substr(s, i - 1, 1) == "R" && (!identifier(s, i - 2) ||
        (substr(s, i - 2, 1) ~ /[LuU]/ && !identifier(s, i - 3)) ||
        (substr(s, i - 3, 2) == "u8" && !identifier(s, i - 4)))) {
      rest = substr(s, i + 1)
      j = index(rest, "(")
      delimiter = substr(rest, 1, j - 1)
      if (j > 0 && j <= 17 && delimiter !~ /[ \t\\)]/) {
        mode = "raw string"
        rawEnd = ")" delimiter "\""
        i += j + 1
        continue
      }
    }
    if (c == "\"") {
      mode = "string"
      i++
      continue
    }
    if (c == "'" && substr(s, i + 1, 1) == "\\") {
      j = index(substr(s, i + 3), "'")
      if (j > 0) {
        i += 3 + j
        out = out " "
        continue
      }
    }
    if (c == "'" && substr(s, i + 2, 1) == "'") {
      i += 3
      out = out " "
      continue
    }
    out = out c
    i++
  }
  return out
}
