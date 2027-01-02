// Copyright 2027 The Coworkerd Authors
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

/* global QuotaExceededError */

// eslint-disable-next-line workerd/require-copyright-header -- The upstream rule only accepts Cloudflare headers.
import assert from 'node:assert/strict';

const cloneError = { name: 'DataCloneError' };

function unsupportedValues() {
  const direct = new DOMException('stop', 'AbortError');
  direct.context = direct;
  const nested = new DOMException('stop', 'AbortError');
  nested.context = new Map([[1, { errors: [nested] }]]);
  const stack = new DOMException('stop', 'AbortError');
  stack.stack = new Set([stack]);
  const quota = new QuotaExceededError('limit', { quota: 40, requested: 41 });
  assert.equal(structuredClone(quota).requested, 41);
  return [direct, nested, stack, quota, { nested: quota }];
}

export class Records {
  constructor(ctx) {
    this.ctx = ctx;
  }

  async fetch(request) {
    const db = this.ctx.storage;
    if (request.method === 'POST') {
      await db.put({ first: 'unchanged', record: 'previous' });
      const socket = new WebSocketPair()[1];
      socket.serializeAttachment('previous');
      for (const value of unsupportedValues()) {
        await assert.rejects(async () => db.put('record', value), cloneError);
        await assert.rejects(
          async () => db.put({ first: 'changed', record: value }),
          cloneError
        );
        assert.throws(() => socket.serializeAttachment(value), cloneError);
        assert.equal(socket.deserializeAttachment(), 'previous');
        assert.equal(await db.get('record'), 'previous');
        assert.equal(await db.get('first'), 'unchanged');
      }

      // The parent is already readable when its child points back to it.
      // Grow the object table while writing the child, then reference it again.
      const child = new DOMException('stop', 'AbortError');
      const parent = { child, again: child };
      parent.self = parent;
      let reads = 0;
      Object.defineProperty(child, 'context', {
        get() {
          ++reads;
          return { parent, items: Array.from({ length: 256 }, () => ({})) };
        },
      });
      await db.put('supported', parent);
      assert.equal(reads, 1);
      socket.serializeAttachment(parent);
      assert.equal(reads, 2);
      checkReferences(socket.deserializeAttachment());
      await db.sync();
    } else {
      const records = await db.list();
      assert.equal(records.get('first'), 'unchanged');
      assert.equal(records.get('record'), 'previous');
      checkReferences(records.get('supported'));
    }
    return new Response('ok');
  }
}

function checkReferences(value) {
  assert.equal(value.self, value);
  assert.equal(value.child, value.again);
  assert.equal(value.child.context.parent, value);
  assert.equal(value.child.context.items.length, 256);
}

export const storageAndAttachments = {
  async test(controller, env) {
    const stub = env.ns.get(env.ns.idFromName('records'));
    for (const method of ['POST', 'GET']) {
      const response = await stub.fetch('https://example.org/', { method });
      assert.equal(await response.text(), 'ok');
    }
  },
};
