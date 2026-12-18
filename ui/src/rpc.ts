import { fromJson, ScalarType, toJson, type DescField, type DescMessage, type DescMethod, type JsonValue, type Message } from '@bufbuild/protobuf';
import { createClient, type CallOptions, type Transport } from '@connectrpc/connect';
import { AgentService, AssetService, AuthService, GraphService, JobService, RunService, UserService } from './gen/rayflow/v1/rayflow_pb';

const services = [AgentService, AssetService, AuthService, GraphService, JobService, RunService, UserService];
const procedures = new Map<string, DescMethod>();
for (const service of services) {
  for (const method of service.methods) {
    if (method.methodKind === 'unary') procedures.set(`${service.name}/${method.name}`, method);
  }
}

export function procedureDescriptor(procedure: string): DescMethod {
  const descriptor = procedures.get(procedure);
  if (!descriptor) throw new Error(`Unknown RPC procedure ${procedure}`);
  return descriptor;
}

type Unary = (message: Message, options?: CallOptions) => Promise<Message>;

export function createRpcClient(transport: Transport) {
  const clients = new Map(services.map((service) => [service.typeName, createClient(service, transport) as Record<string, Unary>]));
  return async (procedure: string, request: object, options?: CallOptions): Promise<unknown> => {
    const method = procedureDescriptor(procedure);
    const client = clients.get(method.parent.typeName);
    if (!client) throw new Error(`Unknown RPC service ${method.parent.typeName}`);
    const message = fromJson(method.input, toProtoJson(method.input, request));
    const reply = await client[method.localName](message, options);
    return fromProtoJson(method.output, toJson(method.output, reply, { alwaysEmitImplicit: true, useProtoFieldName: true }));
  };
}

const responseFields: Record<string, string> = {
  ReadGraphResponse: 'graph',
  ReadGraphDraftResponse: 'graph',
  WriteGraphDraftResponse: 'graph',
  PublishGraphDraftResponse: 'graph',
  SharedGraphNodesResponse: 'node_ids',
  GetGraphStateResponse: 'nodes',
  PresignJobArtifactResponse: 'artifact',
  GetSessionResponse: 'user',
  LoginResponse: 'user',
  ResolveUsersResponse: 'users',
};

const wideIntegers = new Set([
  ScalarType.INT64, ScalarType.UINT64, ScalarType.SINT64, ScalarType.FIXED64, ScalarType.SFIXED64,
]);

function fields(value: unknown): Record<string, unknown> {
  if (value == null) return {};
  if (typeof value !== 'object' || Array.isArray(value)) throw new Error('Expected a protobuf message object.');
  return value as Record<string, unknown>;
}

function mapFields(value: unknown, convert: (entry: unknown) => JsonValue): Record<string, JsonValue> {
  return Object.fromEntries(Object.entries(fields(value)).map(([key, entry]) => [key, convert(entry)]));
}

export function toProtoJson(schema: DescMessage, value: unknown): JsonValue {
  switch (schema.name) {
    case 'JsonValue': return encodeJsonValue(value);
    case 'Edge':
      if (Array.isArray(value)) value = { from: value[0], to: value[1] };
      break;
    case 'RunNode':
      if (Array.isArray(value)) value = { node_run: value[0], node: value[1] };
      break;
    case 'PresignOperation':
      if (typeof value === 'string') value = { [value]: {} };
      break;
    case 'Annotations': value = { values: value }; break;
  }
  const wrapper = responseFields[schema.name];
  const input = fields(wrapper ? { [wrapper]: value } : value);
  const output: Record<string, JsonValue> = {};
  for (const field of schema.fields) {
    const entry = input[field.name];
    if (entry === undefined || (entry === null && field.message?.name !== 'JsonValue')) continue;
    switch (field.fieldKind) {
      case 'message': output[field.name] = toProtoJson(field.message, entry); break;
      case 'list':
        if (!Array.isArray(entry)) throw new Error(`Expected a list for ${field.name}.`);
        output[field.name] = field.listKind === 'message'
          ? entry.map((item) => toProtoJson(field.message, item))
          : entry as JsonValue[];
        break;
      case 'map':
        output[field.name] = field.mapKind === 'message'
          ? mapFields(entry, (item) => toProtoJson(field.message, item))
          : entry as JsonValue;
        break;
      default: output[field.name] = entry as JsonValue;
    }
  }
  return output;
}

export function fromProtoJson(schema: DescMessage, value: JsonValue): JsonValue {
  const source = fields(value);
  const output: Record<string, JsonValue> = {};
  for (const field of schema.fields) {
    const entry = (source[field.name] ?? source[field.jsonName]) as JsonValue | undefined;
    if (entry == null) continue;
    switch (field.fieldKind) {
      case 'message': output[field.name] = fromProtoJson(field.message, entry); break;
      case 'list':
        if (!Array.isArray(entry)) throw new Error(`Expected a list for ${field.name}.`);
        output[field.name] = field.listKind === 'message'
          ? entry.map((item) => fromProtoJson(field.message, item))
          : entry;
        break;
      case 'map':
        output[field.name] = field.mapKind === 'message'
          ? mapFields(entry, (item) => fromProtoJson(field.message, item as JsonValue))
          : entry;
        break;
      default: output[field.name] = decodeScalar(field, entry);
    }
  }
  switch (schema.name) {
    case 'JsonValue': return decodeJsonValue(output);
    case 'Edge': return [output.from, output.to];
    case 'RunNode': return [output.node_run, output.node];
    case 'PresignOperation': {
      const [operation, parameters] = Object.entries(output)[0] ?? [];
      if (!operation) throw new Error('Missing signed operation.');
      return Object.keys(fields(parameters)).length ? output : operation;
    }
    case 'Annotations': return output.values ?? {};
  }
  if (schema.fields.some((field) => field.name === 'next_cursor')) output.next_cursor ??= null;
  const wrapper = responseFields[schema.name];
  return wrapper ? output[wrapper] ?? null : output;
}

function decodeScalar(field: DescField, value: JsonValue): JsonValue {
  if (field.fieldKind === 'scalar' && wideIntegers.has(field.scalar) && typeof value === 'string') {
    const number = Number(value);
    // Cursor tokens get passed straight back to the server and must stay exact.
    if (field.name === 'next_cursor' || field.name === 'before') return Number.isSafeInteger(number) ? number : value;
    return number;
  }
  return value;
}

function encodeJsonValue(value: unknown): JsonValue {
  if (value == null) return { null_value: true };
  if (typeof value === 'boolean') return { bool_value: value };
  if (typeof value === 'string') return { string_value: value };
  if (typeof value === 'number') {
    if (!Number.isFinite(value)) return { null_value: true };
    if (Number.isInteger(value)) {
      const integer = BigInt(value);
      if (integer < 0n && integer >= -(1n << 63n)) return { signed_integer: String(integer) };
      if (integer >= 0n && integer < 1n << 64n) return { unsigned_integer: String(integer) };
    }
    return { number: value };
  }
  if (Array.isArray(value)) return { array: { items: value.map(encodeJsonValue) } };
  return { object: { fields: mapFields(value, encodeJsonValue) } };
}

function decodeJsonValue(value: Record<string, JsonValue>): JsonValue {
  if ('array' in value) return (fields(value.array).items ?? []) as JsonValue;
  if ('object' in value) return (fields(value.object).fields ?? {}) as JsonValue;
  return value.bool_value ?? value.string_value ?? value.signed_integer
    ?? value.unsigned_integer ?? value.number ?? null;
}
