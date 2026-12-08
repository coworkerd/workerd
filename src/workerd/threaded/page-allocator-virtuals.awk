# Prints the name of each virtual member function that the body of class PageAllocator declares
# (its nested classes excluded, its destructor too), as a C string literal and a comma.
#
# The class body is read as C++ text, not as lines: comments, string and character literals and
# preprocessor lines are dropped, and the text at the class's own brace depth is cut into
# declarations at each ';', and at each '{' outside parentheses. A declaration is virtual if the
# word `virtual` appears anywhere in it (after an attribute or a macro, on a line of its own, ...),
# and its name is the identifier just before its first '('. A virtual declaration without such a
# name, a class that is not found or not closed, or a class without virtual functions is an
# error: the script says why and exits 1, so the build fails rather than leaving a function out
# of the list the test compares.
function fail(why) {
  printf "page-allocator-virtuals.awk: %s\n", why > "/dev/stderr"
  failed = 1
  exit 1
}
function declaration(text,   head, name) {
  gsub(/[ \t\r\n]+/, " ", text)
  sub(/^ /, "", text)
  while (text ~ /^(public|protected|private) ?:([^:]|$)/) sub(/^(public|protected|private) ?: ?/, "", text)
  if (text !~ /(^|[^A-Za-z0-9_])virtual([^A-Za-z0-9_]|$)/) return
  if (index(text, "(") == 0) fail("a virtual declaration without a parameter list: " text)
  head = substr(text, 1, index(text, "(") - 1)
  if (substr(text, index(text, "(") + 1) ~ /^ ?[*&]/) fail("a declarator in parentheses: " text)
  if (head ~ /~/) return  # the destructor
  if (head ~ /(^|[^A-Za-z0-9_])operator([^A-Za-z0-9_]|$)/) fail("a virtual operator: " text)
  if (!match(head, /[A-Za-z_][A-Za-z0-9_]* ?$/)) fail("no name before '(' in: " text)
  name = substr(head, RSTART, RLENGTH)
  sub(/ $/, "", name)
  if (name == "virtual") fail("no name before '(' in: " text)
  printf "\"%s\",\n", name
  count++
}
# Reads one line of the class, from its opening brace on.
function scan(line,   i, n, c, next2) {
  if (!incomment && line ~ /^[ \t]*#/) return
  n = length(line)
  for (i = 1; i <= n; i++) {
    c = substr(line, i, 1)
    next2 = substr(line, i, 2)
    if (incomment) {
      if (next2 == "*/") {
        incomment = 0
        i++
      }
      continue
    }
    if (quote != "") {
      if (c == "\\") i++
      else if (c == quote) quote = ""
      continue
    }
    if (next2 == "//") break
    if (next2 == "/*") {
      incomment = 1
      i++
      continue
    }
    if (c == "\"" || c == "'") {
      quote = c
      continue
    }
    if (c == "{") {
      if (depth == 1 && parens == 0) {
        declaration(text)
        text = ""
      }
      depth++
      continue
    }
    if (c == "}") {
      depth--
      if (depth == 0) {
        inside = 0
        return
      }
      if (depth == 1 && parens == 0) text = ""
      continue
    }
    if (depth != 1) continue
    if (c == "(") parens++
    if (c == ")") parens--
    if (c == ";" && parens == 0) {
      declaration(text)
      text = ""
      continue
    }
    text = text c
  }
  text = text " "
}
!started && /^[ \t]*class[ \t]+([A-Za-z0-9_]+[ \t]+)*PageAllocator[ \t]*(final[ \t]*)?(:[^{;]*)?\{/ {
  started = 1
  inside = 1
  scan(substr($0, index($0, "{")))
  next
}
inside { scan($0) }
END {
  if (failed) exit 1
  if (!started) fail("class PageAllocator not found")
  if (inside) fail("class PageAllocator not closed")
  if (count == 0) fail("class PageAllocator declares no virtual function")
}
