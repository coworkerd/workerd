// Copyright (c) 2025 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0
import { deepStrictEqual, strictEqual, throws } from 'node:assert';

export const test = {
  test() {
    strictEqual(
      Reflect.getOwnPropertyDescriptor(Headers, 'prototype').writable,
      false
    );
  },
};

export const sparseHeaders = {
  test() {
    // Insert out of order, with common names from both ends of the ID range.
    const headers = new Headers();
    headers.append('WWW-Authenticate', 'Basic');
    headers.append('Set-Cookie', 'a=1');
    headers.append('X-Custom', 'extra');
    headers.append('Host', 'old');
    headers.append('Accept-Charset', 'utf-8');
    headers.append('set-cookie', 'b=2');
    headers.set('HOST', 'new');
    headers.delete('host');
    headers.delete('host');
    headers.set('Host', 'example.org');
    headers.append('www-authenticate', 'Bearer');

    const copy = new Headers(headers);
    headers.delete('accept-charset');
    headers.delete('www-authenticate');
    headers.set('Set-Cookie', 'c=3');
    strictEqual(headers.get('www-authenticate'), null);
    strictEqual(headers.get('set-cookie'), 'c=3');
    const cookies = copy.getSetCookie
      ? copy.getSetCookie()
      : copy.getAll('set-cookie');
    deepStrictEqual(cookies, ['a=1', 'b=2']);
    copy.delete('SET-cookie');
    deepStrictEqual([...copy], [
      ['accept-charset', 'utf-8'],
      ['host', 'example.org'],
      ['www-authenticate', 'Basic, Bearer'],
      ['x-custom', 'extra'],
    ]);

    const immutable = Response.redirect('https://example.org/').headers;
    throws(() => immutable.delete('Location'), TypeError);
    const mutable = new Headers(immutable);
    mutable.delete('location');
    strictEqual(mutable.has('location'), false);
    strictEqual(immutable.has('location'), true);
  },
};
