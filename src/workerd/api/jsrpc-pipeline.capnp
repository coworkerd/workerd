# Copyright (c) 2026 Cloudflare, Inc.
# Licensed under the Apache 2.0 license found in the LICENSE file or at:
#     https://opensource.org/licenses/Apache-2.0

@0x9e3fec0ad1bc1877;

using Cxx = import "/capnp/c++.capnp";
$Cxx.namespace("workerd::api");

# Private view of JsRpcTarget.CallResults. The first four ordinals and the
# data section must match worker-interface.capnp. The node mirrors this
# extension in its CallResults view. Older consumers still receive the
# actual callPipeline, so ignoring the hint always works.
struct JsRpcPipelineInfo {
  result @0 :AnyPointer;
  callPipeline @1 :Capability;
  hasDisposer @2 :Bool;
  obsolete3 @3 :Capability;
  primitivePipeline @4 :Bool;
}
