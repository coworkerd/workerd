# Prints the name of each virtual member function that the body of class PageAllocator declares
# (its nested classes excluded, its destructor too), as a C string literal and a comma.
/^class PageAllocator \{/ { inside = 1; depth = 0 }
inside {
  line = $0
  sub(/\/\/.*/, "", line)
  if (depth == 1 && line ~ /^[ \t]*virtual[ \t]/ && line !~ /~/) {
    name = line
    sub(/\(.*/, "", name)
    count = split(name, words, /[ \t*&]+/)
    printf "\"%s\",\n", words[count]
  }
  depth += gsub(/\{/, "{", line) - gsub(/\}/, "}", line)
  if (depth == 0 && line ~ /\}/) inside = 0
}
