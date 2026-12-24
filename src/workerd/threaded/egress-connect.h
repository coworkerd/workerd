// Copyright (c) 2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0
#pragma once

#include <workerd/io/socket-tunnel.h>

#include <kj/io.h>

namespace workerd::threaded {

// Called once before the child starts its threads or restricts system calls.
void loadEgressRoots(kj::AutoCloseFd fd);

// One CONNECT per stream. The node sees only records, including for TLS handshakes.
kj::Own<SocketTunnel> newEgressStream(kj::Own<kj::AsyncIoStream> tunnel, bool halfOpen = false);

kj::Promise<void> connectEgress(kj::HttpClient& client,
    kj::Timer& timer,
    const kj::HttpHeaderTable& table,
    kj::HttpHeaderId sourceId,
    kj::HttpHeaderId errorId,
    kj::StringPtr identity,
    kj::StringPtr authority,
    kj::HttpService::ConnectResponse& response,
    kj::HttpConnectSettings settings,
    kj::Function<void()> answered);

}  // namespace workerd::threaded
