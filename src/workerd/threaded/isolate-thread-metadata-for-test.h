// Copyright (c) 2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

#pragma once

namespace v8 {
class Isolate;
}

namespace workerd::threaded::test {

// The pinned Linux V8 exports this private lookup. Use the symbol directly in the test so we
// can observe the real table without exposing V8 implementation headers to JSG. The V8 public
// API only provides the discard operation.
extern "C" const void* findThreadData(v8::Isolate*) asm(
    "_ZN2v88internal7Isolate30FindPerThreadDataForThisThreadEv");

}  // namespace workerd::threaded::test
