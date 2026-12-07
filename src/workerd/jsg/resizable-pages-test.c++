// Copyright (c) 2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

#include "jsg-test.h"

#include <limits>
#include <string>

namespace workerd::jsg::test {
namespace {

// V8 takes the pages of a buffer that JavaScript resizes in place from the page allocator of the
// embedder's v8::ArrayBuffer::Allocator, when that is not the one V8 would use (V8 patch 0059).
// This is V8's own unittest of that patch (ResizableArrayBufferPagesTest in
// test/unittests/api/v8-array-buffer-unittest.cc), which this build does not run.
V8System v8System;

// Forwards to another page allocator and counts the bytes it holds: those reserved, and those
// made accessible, of which it refuses more than a limit. The test makes one resizable buffer,
// whose accessible bytes are a prefix of its reservation.
class CommitLimitingPageAllocator final: public v8::PageAllocator {
 public:
  explicit CommitLimitingPageAllocator(v8::PageAllocator* inner): inner(inner) {}

  size_t reserved = 0;
  size_t committed = 0;
  size_t commitLimit = std::numeric_limits<size_t>::max();

  size_t AllocatePageSize() override {
    return inner->AllocatePageSize();
  }
  size_t CommitPageSize() override {
    return inner->CommitPageSize();
  }
  void SetRandomMmapSeed(int64_t seed) override {
    inner->SetRandomMmapSeed(seed);
  }
  void* GetRandomMmapAddr() override {
    return inner->GetRandomMmapAddr();
  }
  void* AllocatePages(
      void* address, size_t length, size_t alignment, Permission permissions) override {
    KJ_EXPECT(permissions == kNoAccess);
    void* result = inner->AllocatePages(address, length, alignment, permissions);
    if (result != nullptr) reserved += length;
    return result;
  }
  bool FreePages(void* address, size_t length) override {
    reserved -= length;
    committed = 0;
    return inner->FreePages(address, length);
  }
  bool ReleasePages(void* address, size_t length, size_t newLength) override {
    return inner->ReleasePages(address, length, newLength);
  }
  bool SetPermissions(void* address, size_t length, Permission permissions) override {
    if (permissions == kNoAccess) {
      committed -= length;
    } else {
      if (length > commitLimit) return false;
      committed = length;
    }
    return inner->SetPermissions(address, length, permissions);
  }
  bool DecommitPages(void* address, size_t size) override {
    return inner->DecommitPages(address, size);
  }

 private:
  v8::PageAllocator* const inner;
};

// The default allocator, with a page allocator of its own.
class PageLimitingAllocator final: public v8::ArrayBuffer::Allocator {
 public:
  PageLimitingAllocator()
      : inner(v8::ArrayBuffer::Allocator::NewDefaultAllocator()),
        pages(inner->GetPageAllocator()) {}

  void* Allocate(size_t length) override {
    return inner->Allocate(length);
  }
  void* AllocateUninitialized(size_t length) override {
    return inner->AllocateUninitialized(length);
  }
  void Free(void* data, size_t length) override {
    inner->Free(data, length);
  }
  v8::PageAllocator* GetPageAllocator() override {
    return &pages;
  }

  std::unique_ptr<v8::ArrayBuffer::Allocator> inner;
  CommitLimitingPageAllocator pages;
};

KJ_TEST("a resizable ArrayBuffer takes its pages from the embedder's page allocator") {
  PageLimitingAllocator allocator;
  auto& pages = allocator.pages;
  v8::Isolate::CreateParams params;
  params.array_buffer_allocator = &allocator;
  auto* isolate = v8::Isolate::New(params);
  const size_t page = pages.AllocatePageSize();
  {
    v8::Locker locker(isolate);
    v8::Isolate::Scope entered(isolate);
    v8::HandleScope handles(isolate);
    auto context = v8::Context::New(isolate);
    v8::Context::Scope inContext(context);
    auto run = [&](const std::string& code) {
      auto source = v8::String::NewFromUtf8(isolate, code.c_str()).ToLocalChecked();
      return v8::Script::Compile(context, source).ToLocalChecked()->Run(context).ToLocalChecked();
    };
    const std::string p = std::to_string(page);

    run("globalThis.rab = new ArrayBuffer(" + p + ", {maxByteLength: 16 * " + p + "});");
    KJ_EXPECT(pages.reserved == 16 * page, pages.reserved, page);
    KJ_EXPECT(pages.committed == page, pages.committed, page);

    run("rab.resize(4 * " + p + ");");
    KJ_EXPECT(pages.committed == 4 * page, pages.committed, page);

    // A refused commit is a RangeError; the buffer keeps its length.
    pages.commitLimit = 4 * page;
    KJ_EXPECT(run("try { rab.resize(8 * " + p + "); false; } catch (e) { e instanceof RangeError; }")
                  ->IsTrue());
    KJ_EXPECT(pages.committed == 4 * page, pages.committed, page);
    KJ_EXPECT(run("rab.byteLength === 4 * " + p)->IsTrue());

    // Shrinking returns the pages past the new length.
    pages.commitLimit = std::numeric_limits<size_t>::max();
    run("rab.resize(" + p + " + 1);");
    KJ_EXPECT(pages.committed == 2 * page, pages.committed, page);

    // A WebAssembly memory keeps V8's page allocator.
    run("globalThis.memory = new WebAssembly.Memory({initial: 1, maximum: 2});");
    KJ_EXPECT(pages.reserved == 16 * page, pages.reserved, page);
  }
  // The pages are freed through the embedder's page allocator.
  isolate->Dispose();
  KJ_EXPECT(pages.reserved == 0, pages.reserved);
}

}  // namespace
}  // namespace workerd::jsg::test
