// Maps a request URL to a file of the built dashboard (dashboard/dist), so the dashboard
// server can serve the page and /events from one origin without Vite.
//
// The URL comes from the network, so the decoded path is resolved and then checked to still
// be inside the root: cleaning up the string instead misses cases (an encoded %2f or %5c only
// becomes a separator after decoding; on Windows a path like C:/x is absolute).
import { extname, isAbsolute, relative, resolve, sep } from 'node:path';

const CONTENT_TYPES: Record<string, string> = {
  '.html': 'text/html; charset=utf-8',
  '.js': 'text/javascript; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.svg': 'image/svg+xml',
  '.png': 'image/png',
  '.ico': 'image/x-icon',
  '.json': 'application/json',
};

// Vite puts a content hash in every file name under assets/, so a new build means new names:
// those can be cached for good. index.html keeps its name, so the browser must revalidate it.
const IMMUTABLE = 'public, max-age=31536000, immutable';
const REVALIDATE = 'no-cache';

export type StaticTarget =
  | { kind: 'file'; path: string; contentType: string; cacheControl: string }
  | { kind: 'not-found' }
  | { kind: 'bad-request' };

/** The file under `root` that `url` (a request target like "/assets/x.js?v=1") names. */
export function staticTarget(url: string, root: string): StaticTarget {
  // The WHATWG parser drops the query, collapses . and .. segments (also %2e%2e) and turns
  // backslashes into slashes; it doesn't decode %2f, %5c or anything else.
  const pathname = new URL(url, 'http://localhost').pathname;

  let decoded: string;
  try {
    decoded = decodeURIComponent(pathname);
  } catch {
    return { kind: 'bad-request' }; // malformed percent-encoding
  }
  if (decoded.includes('\0')) return { kind: 'bad-request' };

  const relativePath = decoded === '/' ? 'index.html' : decoded.slice(1);
  // Only whitelisted extensions: this also rules out directories and extensionless paths.
  const contentType = CONTENT_TYPES[extname(relativePath).toLowerCase()];
  if (!contentType) return { kind: 'not-found' };

  const base = resolve(root);
  const path = resolve(base, relativePath);
  const rel = relative(base, path);
  if (rel === '' || rel === '..' || rel.startsWith(`..${sep}`) || isAbsolute(rel)) return { kind: 'not-found' };

  const cacheControl = rel.startsWith(`assets${sep}`) ? IMMUTABLE : REVALIDATE;
  return { kind: 'file', path, contentType, cacheControl };
}
