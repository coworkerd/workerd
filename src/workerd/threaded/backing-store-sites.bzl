"""Where the code built into a binary makes an ArrayBuffer backing store.

The isolate's memory count reads the bytes of V8's external memory that are not in an ArrayBuffer
it sweeps, so a backing store whose memory comes from neither the budget's ArrayBuffer allocator
nor its page allocator is in no part of the count. `backing_store_sites` reads every C, C++ and
Rust source file the binaries are built from (V8 itself aside: it accounts for its own stores),
with backing-store-sites.awk, and fails when the calls it finds differ from the list. It fails too
on a target linked into a binary from files it does not read: a prebuilt library or object
(cc_import, or such a file in srcs), and libraries named in dynamic_deps or
additional_linker_inputs. It does not read what the toolchains link (the C and C++ standard
libraries, Rust's standard library) or the system libraries named in linkopts. A target that
depends on the rule does not build when it fails.
"""

_EXTENSIONS = ["c", "cc", "cpp", "cxx", "c++", "h", "hh", "hpp", "hxx", "h++", "inc", "ipp", "rs"]

_V8 = Label("@v8//:BUILD.bazel").repo_name

# The attributes that name the files a target is compiled from, and those through which a
# target's code is linked into the binary. Attributes in the exec configuration (tools, build
# scripts and procedural macros, which run while building) and the toolchains are not followed.
_FILE_ATTRIBUTES = ["srcs", "hdrs", "textual_hdrs", "additional_compiler_inputs", "compile_data"]
_DEPENDENCY_ATTRIBUTES = ["deps", "implementation_deps", "link_deps", "actual", "malloc"]

# Attributes through which a target links files the aspect does not read, and the extensions of
# prebuilt code in srcs.
_UNREAD_ATTRIBUTES = ["dynamic_deps", "additional_linker_inputs"]
_PREBUILT = ["a", "o", "so", "lo", "dylib", "rlib"]

_SourceFilesInfo = provider(
    doc = "The source files of a target and of the targets linked into it.",
    fields = {"files": "depset of File, directories included"},
)

def _wanted(file):
    return file.owner.repo_name != _V8 and (file.is_directory or file.extension in _EXTENSIONS)

def _source_files_impl(target, ctx):
    rule = ctx.rule
    if target.label.repo_name != _V8:
        unread = [a for a in _UNREAD_ATTRIBUTES if getattr(rule.attr, a, None)]
        unread += [f.short_path for f in getattr(rule.files, "srcs", []) if f.extension in _PREBUILT]
        if rule.kind == "cc_import":
            unread.append("cc_import")
        if unread:
            fail("%s links code the backing-store check does not read: %s" % (target.label, unread))
    direct = []
    for attribute in _FILE_ATTRIBUTES:
        direct.extend([f for f in getattr(rule.files, attribute, []) if _wanted(f)])
    transitive = []
    if rule.kind == "cargo_build_script":
        # A crate's build script can compile C or C++ from its data into the crate, and
        # writes Rust the crate includes into its output directory. Its dependencies are in the
        # exec configuration, and its link_deps are among the crate's own.
        direct.extend([f for f in rule.files.data if _wanted(f)])
        direct.extend([f for f in target[DefaultInfo].files.to_list() if f.is_directory and _wanted(f)])
    else:
        for attribute in _DEPENDENCY_ATTRIBUTES:
            value = getattr(rule.attr, attribute, None)
            if value == None:
                continue
            for dependency in (value if type(value) == "list" else [value]):
                if _SourceFilesInfo in dependency:
                    transitive.append(dependency[_SourceFilesInfo].files)
    return [_SourceFilesInfo(files = depset(direct, transitive = transitive))]

_source_files = aspect(
    implementation = _source_files_impl,
    attr_aspects = _DEPENDENCY_ATTRIBUTES,
)

def _line(file):
    if file.extension not in _EXTENSIONS:
        return None
    return file.path + "\t" + file.short_path

def _backing_store_sites_impl(ctx):
    files = depset(transitive = [b[_SourceFilesInfo].files for b in ctx.attr.binaries])
    listed = ctx.actions.args()
    listed.add_all(files, map_each = _line, expand_directories = True)
    listed.set_param_file_format("multiline")
    listed.use_param_file("%s", use_always = True)
    output = ctx.actions.declare_file(ctx.label.name + ".inc")
    scanned = ctx.actions.declare_file(ctx.label.name + ".files")
    ctx.actions.run_shell(
        inputs = depset([ctx.file.script, ctx.file.allowlist], transitive = [files]),
        outputs = [output, scanned],
        command = 'cp "$5" "$4" && awk -v names="$1" -v allowlist="$2" -f "$3" "$5" > "$6"',
        arguments = [
            ctx.actions.args().add(" ".join(ctx.attr.names)).add(ctx.file.allowlist).add(ctx.file.script).add(scanned),
            listed,
            ctx.actions.args().add(output),
        ],
        mnemonic = "BackingStoreSites",
        progress_message = "Listing where %{label} makes ArrayBuffer backing stores",
        use_default_shell_env = True,
    )
    return [
        DefaultInfo(files = depset([output])),
        OutputGroupInfo(scanned = depset([scanned])),
    ]

backing_store_sites = rule(
    implementation = _backing_store_sites_impl,
    doc = "Prints the calls that make a backing store as C string literals, when they are the " +
          "calls `allowlist` lists; fails otherwise. The `scanned` output group lists the files read.",
    attrs = {
        "binaries": attr.label_list(aspects = [_source_files]),
        "names": attr.string_list(mandatory = True),
        "allowlist": attr.label(allow_single_file = True, mandatory = True),
        "script": attr.label(allow_single_file = True, mandatory = True),
    },
)
