import { expect, type Page, type Request, type Route } from '@playwright/test';
import { fromJson, toJson, type DescMethod } from '@bufbuild/protobuf';
import { fromProtoJson, procedureDescriptor, toProtoJson } from '../src/rpc';

export function rpcBody<T = Record<string, unknown>>(request: Request): T {
  expect(request.method()).toBe('POST');
  expect(request.headers()['content-type']).toBe('application/json');
  expect(request.headers()['connect-protocol-version']).toBe('1');
  const procedure = new URL(request.url()).pathname.split('/rayflow.v1.')[1];
  const method = procedureDescriptor(procedure);
  const body = request.postDataJSON();
  expect(body).not.toHaveProperty('json');
  const message = fromJson(method.input, body);
  return fromProtoJson(method.input, toJson(method.input, message, { alwaysEmitImplicit: true })) as T;
}

export function matchesRpc(procedure: string, fields: Record<string, unknown> = {}) {
  const path = `/api/v1/rayflow.v1.${procedure}`;
  return (request: Request) => {
    if (new URL(request.url()).pathname !== path) return false;
    const body = rpcBody(request);
    return Object.entries(fields).every(([name, value]) => body[name] === value);
  };
}

type Reply = { json?: unknown; status?: number };

export function mockRpc(
  page: Page,
  procedure: string,
  fields: Record<string, unknown>,
  handle: (route: { request: () => Request; fulfill: (reply: Reply) => Promise<void> }) => void | Promise<void>,
) {
  const matches = matchesRpc(procedure, fields);
  return page.route(`**/api/v1/rayflow.v1.${procedure}`, (route) => {
    if (!matches(route.request())) return route.fallback();
    return handle({
      request: () => route.request(),
      fulfill: (reply) => replyRpc(route, procedureDescriptor(procedure), reply),
    });
  });
}

function replyRpc(route: Route, method: DescMethod, { json, status = 200 }: Reply) {
  if (status >= 400) return route.fulfill({ status, json });
  const message = fromJson(method.output, toProtoJson(method.output, json));
  return route.fulfill({ status, json: toJson(method.output, message) });
}
