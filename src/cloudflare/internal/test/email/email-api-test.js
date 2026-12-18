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
