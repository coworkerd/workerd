// Copyright 2026 The Coworkerd Authors
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

// eslint-disable-next-line workerd/require-copyright-header -- The upstream rule only accepts Cloudflare headers.
import { strictEqual } from 'node:assert';
import { EmailMessage } from 'cloudflare:email';

export const emailMessage = {
  async test() {
    const from = 'sender@example.com';
    const to = 'recipient@example.com';
    const raw = 'Subject: Test\r\n\r\nHello, 世界!';
    const message = new EmailMessage(from, to, raw);
    strictEqual(message.from, from);
    strictEqual(message.to, to);
    const stream = message.raw;
    strictEqual(stream instanceof ReadableStream, true);
    strictEqual(new EmailMessage(from, to, stream).raw, stream);
    strictEqual(await new Response(stream).text(), raw);
  },
};
