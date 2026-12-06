"""Repository rule that downloads V8 and applies all patches in a directory."""

def _v8_archive_impl(ctx):
    ctx.download_and_extract(
        url = ctx.attr.url,
        integrity = ctx.attr.integrity,
        stripPrefix = ctx.attr.strip_prefix,
    )
    patches_dir = ctx.path(ctx.attr.patches_dir)
    ctx.watch_tree(patches_dir)
    by_name = {
        p.basename: p
        for p in patches_dir.readdir()
        if not p.is_dir and p.basename.endswith(".patch")
    }
    patches = sorted([name for name in by_name if name not in ctx.attr.patches_last]) + ctx.attr.patches_last
    if patches:
        ctx.report_progress("Patching repository")
    for name in patches:
        ctx.patch(by_name[name], strip = 1)
    return ctx.repo_metadata(reproducible = True)

v8_archive = repository_rule(
    implementation = _v8_archive_impl,
    attrs = {
        "url": attr.string(mandatory = True),
        "integrity": attr.string(mandatory = True),
        "strip_prefix": attr.string(mandatory = True),
        "patches_dir": attr.label(mandatory = True),
        "patches_last": attr.string_list(),
    },
)
