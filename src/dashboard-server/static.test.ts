import { resolve, sep } from 'node:path';
import { describe, expect, it } from 'vitest';
import { staticTarget } from './static.ts';

const root = resolve('/srv/dashboard/dist');

describe('staticTarget', () => {
  it('serves index.html for / and ignores the query', () => {
    for (const url of ['/', '/?x=1', '/index.html']) {
      expect(staticTarget(url, root)).toEqual({
        kind: 'file',
        path: resolve(root, 'index.html'),
        contentType: 'text/html; charset=utf-8',
        cacheControl: 'no-cache',
      });
    }
  });

  it('serves hashed assets as immutable, with a type from the extension', () => {
    expect(staticTarget('/assets/index-6z45l4b9.js', root)).toEqual({
      kind: 'file',
      path: resolve(root, 'assets', 'index-6z45l4b9.js'),
      contentType: 'text/javascript; charset=utf-8',
      cacheControl: 'public, max-age=31536000, immutable',
    });
    expect(staticTarget('/assets/index-C8_6hoK8.CSS', root)).toMatchObject({ contentType: 'text/css; charset=utf-8' });
  });

  it('does not serve directories, extensionless or unknown file types', () => {
    for (const url of ['/assets', '/assets/', '/.env', '/x.ts', '/x.map']) {
      expect(staticTarget(url, root), url).toEqual({ kind: 'not-found' });
    }
  });

  it('refuses malformed percent-encoding and null bytes', () => {
    expect(staticTarget('/%E0%A4%A.js', root)).toEqual({ kind: 'bad-request' });
    expect(staticTarget('/x%00.js', root)).toEqual({ kind: 'bad-request' });
  });

  it('refuses a path that only leaves the root once %2f is decoded', () => {
    expect(staticTarget('/assets/..%2f..%2fpackage.json', root)).toEqual({ kind: 'not-found' });
  });

  it('never resolves to a file outside the root', () => {
    const attacks = [
      '/../package.json', // the URL parser collapses this to /package.json
      '/%2e%2e/package.json',
      '/.%2e/.%2e/package.json',
      '/assets/..%2f..%2f..%2fpackage.json',
      '/..%5c..%5cpackage.json', // a separator only on Windows
      '/..\\..\\package.json',
      '/C:/Windows/x.json', // absolute on Windows
      '/%43:%2fWindows%2fx.json',
      '//evil.example/x.js', // looks protocol-relative
    ];
    for (const url of attacks) {
      const target = staticTarget(url, root);
      if (target.kind === 'file') expect(target.path.startsWith(root + sep), url).toBe(true);
    }
  });
});
