import { useCallback, useEffect, useState } from 'react';
import { Code, ConnectError } from '@connectrpc/connect';
import { createConnectTransport } from '@connectrpc/connect-web';
import { createRpcClient } from './rpc';
import type { Page } from './types';

export class ApiError extends Error {
  constructor(public code: Code, message: string) { super(message); }
}

let client: ReturnType<typeof createRpcClient> | undefined;

export function rpcKey(procedure: string, payload: object = {}): string {
  return JSON.stringify([procedure, payload]);
}

export function api<T>(key: string, options?: RequestInit): Promise<T> {
  const [procedure, payload] = JSON.parse(key) as [string, object];
  return send<T>(procedure, payload, options);
}

export async function send<T>(procedure: string, payload: object = {}, options: RequestInit = {}): Promise<T> {
  client ??= createRpcClient(createConnectTransport({
    baseUrl: `${window.location.origin}/api/v1`,
    fetch: (input, init) => fetch(input, { ...init, credentials: 'same-origin' }),
  }));
  const headers = new Headers(options.headers);
  headers.set('X-Rayflow-Request', '1');
  try {
    return await client(procedure, payload, { headers, signal: options.signal ?? undefined }) as T;
  } catch (failure) {
    const error = ConnectError.from(failure);
    if (error.code === Code.Unauthenticated && !procedure.startsWith('AuthService/')) {
      window.dispatchEvent(new Event('rayflow:unauthorized'));
    }
    throw new ApiError(error.code, error.rawMessage);
  }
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
  procedure: string | null,
  payload: object = {},
  request: (path: string, options: RequestInit) => Promise<Page<T>> = api<Page<T>>,
) {
  const path = procedure === null ? null : rpcKey(procedure, payload);
  const [navigation, setNavigation] = useState<{ path: string | null; cursors: (number | string | undefined)[] }>({ path, cursors: [undefined] });
  const cursors = navigation.path === path ? navigation.cursors : [undefined];
  const before = cursors[cursors.length - 1];
  const result = useRemote<Page<T>>(procedure === null ? null : rpcKey(procedure, { ...payload, limit: 50, before }), request);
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
