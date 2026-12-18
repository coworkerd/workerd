// Copyright (c) 2023 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

export class EmailMessage {
  readonly #from: string;
  readonly #to: string;
  readonly #raw: ReadableStream;

  constructor(from: string, to: string, raw: ReadableStream | string) {
    this.#from = from;
    this.#to = to;
    this.#raw = typeof raw === 'string' ? new Blob([raw]).stream() : raw;
  }

  get from(): string {
    return this.#from;
  }

  get to(): string {
    return this.#to;
  }

  get raw(): ReadableStream {
    return this.#raw;
  }
}

export default { EmailMessage };
