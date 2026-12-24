// Copyright (c) 2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0
#pragma once

#include <kj/compat/http.h>

namespace workerd::threaded {

// One CONNECT per stream. The node sees only records, including for TLS handshakes.
kj::Own<kj::AsyncIoStream> newEgressStream(kj::Own<kj::AsyncIoStream> tunnel);

}  // namespace workerd::threaded
