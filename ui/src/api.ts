import { useCallback, useEffect, useState } from 'react';
import type { Page } from './types';

export class ApiError extends Error {
  constructor(public status: number, message: string) { super(message); }
}

export async function api<T>(path: string, options: RequestInit = {}): Promise<T> {
  const response = await fetch(`/api/v1${path}`, {
    ...options,
    credentials: 'same-origin',
    headers: { 'X-Rayflow-Request': '1', ...(options.body ? { 'Content-Type': 'application/json' } : {}), ...options.headers },
  });
  if (!response.ok) {
    if (response.status === 401 && !path.startsWith('/auth/')) window.dispatchEvent(new Event('rayflow:unauthorized'));
    const text = await response.text();
    let message = text || `Request failed (${response.status})`;
    try { message = JSON.parse(text).error || message; } catch { message = text || message; }
    throw new ApiError(response.status, message);
  }
  if (response.status === 204) return undefined as T;
  return response.json();
}

export function send<T>(path: string, body: unknown, method = 'POST') {
  return api<T>(path, { method, body: JSON.stringify(body) });
}

export function isHttpDownloadUrl(url: unknown): url is string {
  if (typeof url !== 'string' || !/^https?:\/\//i.test(url)) return false;
  try { return Boolean(new URL(url).hostname); }
  catch { return false; }
}

export function useRemote<T>(
  path: string | null,
  request: (path: string, options: RequestInit) => Promise<T> = api<T>,
) {
  const [result, setResult] = useState<{ path: string | null; data?: T; error?: string }>({ path });
  const [loading, setLoading] = useState(true);
  const [revision, setRevision] = useState(0);
  const refresh = useCallback(() => setRevision((value) => value + 1), []);
  useEffect(() => {
    if (!path) { setLoading(false); return; }
    const controller = new AbortController();
    // Let StrictMode clean up its first setup before sending a request.
    const timer = setTimeout(async () => {
      setLoading(true);
      try {
        const data = await request(path, { signal: controller.signal });
        if (!controller.signal.aborted) setResult({ path, data });
      } catch (error) {
        if (!controller.signal.aborted) setResult((previous) => ({
          path, data: previous.path === path ? previous.data : undefined,
          error: error instanceof Error ? error.message : 'Request failed',
        }));
      } finally {
        if (!controller.signal.aborted) setLoading(false);
      }
    }, 0);
    return () => { controller.abort(); clearTimeout(timer); };
  }, [path, request, revision]);
  return { data: result.path === path ? result.data : undefined, error: result.path === path ? result.error : undefined, loading, refresh };
}

export function usePaged<T>(
  path: string | null,
  request: (path: string, options: RequestInit) => Promise<Page<T>> = api<Page<T>>,
) {
  const [navigation, setNavigation] = useState<{ path: string | null; cursors: (number | undefined)[] }>({ path, cursors: [undefined] });
  const cursors = navigation.path === path ? navigation.cursors : [undefined];
  const before = cursors[cursors.length - 1];
  const result = useRemote<Page<T>>(path === null ? null : `${path}${path.includes('?') ? '&' : '?'}limit=50${before === undefined ? '' : `&before=${before}`}`, request);
  return { ...result, page: cursors.length,
    next: () => { if (result.data?.next_cursor != null) setNavigation({ path, cursors: [...cursors, result.data.next_cursor] }); },
    previous: () => setNavigation({ path, cursors: cursors.slice(0, -1) }),
  };
}

export const shortId = (id: string) => id.slice(0, 6);
export const dateTime = (value?: string | null) => value ? new Date(value).toLocaleString() : '—';
export function relativeTime(value: string) {
  const seconds = Math.max(0, Math.floor((Date.now() - new Date(value).getTime()) / 1000));
  if (seconds < 60) return 'Just now';
  if (seconds < 3600) return `${Math.floor(seconds / 60)}m ago`;
  if (seconds < 86400) return `${Math.floor(seconds / 3600)}h ago`;
  return new Date(value).toLocaleDateString(undefined, { month: 'short', day: 'numeric' });
}
export function memory(bytes: number) {
  if (bytes === 0) return '0 B';
  const index = Math.min(3, Math.floor(Math.log(bytes) / Math.log(1024)));
  return `${Number((bytes / 1024 ** index).toFixed(1))} ${['B', 'KiB', 'MiB', 'GiB'][index]}`;
}
