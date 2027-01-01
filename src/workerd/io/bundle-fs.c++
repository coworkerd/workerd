#include "bundle-fs.h"

namespace workerd {
kj::Rc<Directory> getBundleDirectory(const WorkerSource& conf) {
  // Note that we are using a lazy directory here. That means we won't actually
  // build the directory structure out until it is actually accessed in order
  // to avoid unnecessary operations in the case a worker never actually uses
  // this part of the filesystem.

  // Importantly, the WorkerSource we get here won't be sticking around.
  // We need to copy the details we need out of it now...Critically, however,
  // the caller needs to arrange to keep the original source alive for the
  // lifetime of the directory since the directory only contains pointers.
  struct Entry {
    kj::StringPtr name;
    kj::ArrayPtr<const kj::byte> data;
  };
  kj::Vector<Entry> entries;
  KJ_SWITCH_ONEOF(conf.variant) {
    KJ_CASE_ONEOF(script, WorkerSource::ScriptSource) {
      entries.add(Entry{
        .name = script.mainScriptName,
        .data = script.mainScript.asBytes(),
      });
    }
    KJ_CASE_ONEOF(modules, WorkerSource::ModulesSource) {
      for (auto& module: modules.modules) {
        KJ_SWITCH_ONEOF(module.content) {
          KJ_CASE_ONEOF(esModule, WorkerSource::EsModule) {
            entries.add(Entry{
              .name = module.name,
              .data = esModule.body.asBytes(),
            });
          }
          KJ_CASE_ONEOF(commonJsModule, WorkerSource::CommonJsModule) {
            entries.add(Entry{
              .name = module.name,
              .data = commonJsModule.body.asBytes(),
            });
          }
          KJ_CASE_ONEOF(textModule, WorkerSource::TextModule) {
            entries.add(Entry{
              .name = module.name,
              .data = textModule.body.asBytes(),
            });
          }
          KJ_CASE_ONEOF(dataModule, WorkerSource::DataModule) {
            entries.add(Entry{
              .name = module.name,
              .data = dataModule.body,
            });
          }
          KJ_CASE_ONEOF(wasmModule, WorkerSource::WasmModule) {
            entries.add(Entry{
              .name = module.name,
              .data = wasmModule.body,
            });
          }
          KJ_CASE_ONEOF(jsonModule, WorkerSource::JsonModule) {
            entries.add(Entry{
              .name = module.name,
              .data = jsonModule.body.asBytes(),
            });
          }
          KJ_CASE_ONEOF(pythonModule, WorkerSource::PythonModule) {
            entries.add(Entry{
              .name = module.name,
              .data = pythonModule.body.asBytes(),
            });
          }
          KJ_CASE_ONEOF(pythonRequirement, WorkerSource::ObsoletePythonRequirement) {
            // Just ignore it.
          }
          KJ_CASE_ONEOF(capnpModule, WorkerSource::CapnpModule) {
            // Capnp modules are not supported in the bundle.
            // Just ignore it.
          }
        }
      }
    }
  }

  return getLazyDirectoryImpl([entries = entries.releaseAsArray()]() {
    Directory::Builder builder;
    // Defense-in-depth: reject module names whose parsed path exceeds a sane
    // segment count. Legitimate module paths are short (e.g. "src/util/helpers.js");
    // pathologically deep names can never be addressed by node:fs anyway.
    static constexpr size_t kMaxBundlePathDepth = 1024;
    struct ParsedEntry {
      kj::ArrayPtr<const kj::byte> data;
      kj::Path path;
      bool hasQueryOrHash;
    };
    kj::Vector<ParsedEntry> parsed;
    for (auto& entry: entries) {
      auto url = KJ_UNWRAP_OR(jsg::Url::tryParse(entry.name, "file:///"_kj), continue);
      // If the name is not a valid file URL path, ignore it.
      if (url.getProtocol() != "file:"_kj) {
        continue;
      }
      auto path = KJ_UNWRAP_OR(fileUrlToPath(url), continue);
      if (path.size() == 0) {
        continue;
      }
      if (path.size() > kMaxBundlePathDepth) {
        KJ_LOG(WARNING, "Skipping overly deep module path", path.size());
        continue;
      }
      const bool hasQueryOrHash = url.getSearch().size() > 0 || url.getHash().size() > 0;
      parsed.add(ParsedEntry{entry.data, kj::mv(path), hasQueryOrHash});
    }

    // Track claimed file/directory nodes iteratively so conflicting module names
    // (such as "a" next to "a/b", or "a" next to "a?x" which shares pathname "/a")
    // do not fail lazy materialization. Plain paths without query/hash take precedence
    // over query/hash specifiers; within each pass, the first module in bundle order wins.
    struct PathNode {
      bool isFile = false;
      kj::HashMap<kj::String, kj::Own<PathNode>> children;
    };
    PathNode claimed;
    auto tryClaimPath = [](PathNode& root, kj::PathPtr path) -> bool {
      const PathNode* check = &root;
      for (size_t i = 0; i < path.size(); ++i) {
        if (check->isFile) return false;
        KJ_IF_SOME(child, check->children.find(path[i])) {
          check = child.get();
        } else {
          check = nullptr;
          break;
        }
      }
      if (check != nullptr) return false;
      PathNode* curr = &root;
      for (size_t i = 0; i < path.size(); ++i) {
        auto& child = curr->children.findOrCreate(
            path[i], [&]() -> kj::HashMap<kj::String, kj::Own<PathNode>>::Entry {
          return {kj::str(path[i]), kj::heap<PathNode>()};
        });
        curr = child.get();
      }
      curr->isFile = true;
      return true;
    };

    for (bool includeQueryOrHash: {false, true}) {
      for (auto& item: parsed) {
        if (item.hasQueryOrHash != includeQueryOrHash) continue;
        if (!tryClaimPath(claimed, item.path)) continue;
        builder.addPath(item.path, File::newReadable(item.data));
      }
    }
    return builder.finish();
  });
}

}  // namespace workerd
