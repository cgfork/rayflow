import { api } from './api';
import { isJsonObject } from './graph';
import type { Graph, GraphNode, Input, NodeRun, NodeSettings, Output, Page, RunView } from './types';

type DagOutput = { name: string; kind: Output['kind'] };
type DagInput = { node_id: string; output: DagOutput };

interface DagNode {
  id: string;
  name: string;
  node_type: string;
  settings?: { config: unknown; overrides?: Record<string, unknown> };
  inputs: DagInput[];
  outputs: DagOutput[];
  assets?: { asset_name: string; asset_id: string }[];
}

export interface Dag extends Omit<Graph, 'node_count' | 'nodes'> {
  nodes: DagNode[];
}

type DagRunView = Omit<RunView, 'graph' | 'node_runs'> & { graph: Dag; node_runs: [NodeRun, DagNode][] };

function encodeResources(resource: NodeSettings['resource']) {
  return {
    cpu_millicores: Math.round(resource.cpu_cores * 1000),
    memory_bytes: resource.memory_bytes,
    gpu_memory_bytes: resource.gpu_memory_bytes ?? null,
  };
}

function encodeSettings(node: GraphNode): NonNullable<DagNode['settings']> {
  const { config, resource, timeout, overrides } = node.settings;
  return {
    config: { ...config, ...encodeResources(resource), timeout },
    overrides: Object.fromEntries(Object.entries(overrides ?? {}).map(([name, override]) => [
      name, {
        ...override.config,
        ...override.resource && encodeResources(override.resource),
        ...override.timeout && { timeout: override.timeout },
        annotation_match: override.annotation_match ?? '',
      },
    ])),
  };
}

export function toDag(graph: Graph): Dag {
  const { nodes, node_count: _, ...fields } = graph;
  const producers = new Map<string, DagInput | null>();
  for (const node of nodes) {
    for (const output of node.outputs) {
      const source = `${node.name}.${output.file_name}`;
      producers.set(source, producers.has(source) ? null : {
        node_id: node.id, output: { name: output.file_name, kind: output.kind },
      });
    }
  }
  return {
    ...fields,
    nodes: nodes.map((node) => ({
      ...node,
      settings: encodeSettings(node),
      inputs: node.inputs.map((input) => producers.get(input.source) ?? {
        node_id: '00000000-0000-0000-0000-000000000000',
        output: { name: input.source, kind: 'File' },
      }),
      outputs: node.outputs.map((output) => ({ name: output.file_name, kind: output.kind })),
      assets: node.assets.map((asset) => ({ asset_name: asset.file_name, asset_id: asset.asset_id })),
    })),
  };
}

function decodeSettings(raw: unknown) {
  const { cpu_millicores, memory_bytes, gpu_memory_bytes, timeout, ...config } =
    isJsonObject(raw) ? raw : {};
  return {
    config,
    resource: {
      cpu_cores: typeof cpu_millicores === 'number' ? cpu_millicores / 1000 : 0,
      memory_bytes: typeof memory_bytes === 'number' ? memory_bytes : 0,
      gpu_memory_bytes: typeof gpu_memory_bytes === 'number' ? gpu_memory_bytes : null,
    },
    timeout: typeof timeout === 'string' ? timeout : typeof timeout === 'number' ? `${timeout}s` : '0s',
  };
}

function decodeNode(node: DagNode, names: Map<string, string>): GraphNode {
  const settings = decodeSettings(node.settings?.config);
  const overrides = Object.entries(node.settings?.overrides ?? {}).map(([name, raw]) => {
    const { annotation_match, ...fields } = isJsonObject(raw) ? raw : {};
    const override = decodeSettings(fields);
    return [name, {
      annotation_match: typeof annotation_match === 'string' && annotation_match ? annotation_match : null,
      config: Object.keys(override.config).length ? override.config : null,
      resource: 'cpu_millicores' in fields ? override.resource : null,
      timeout: 'timeout' in fields ? override.timeout : null,
    }] as const;
  });
  return {
    ...node,
    settings: { ...settings, ...(overrides.length && { overrides: Object.fromEntries(overrides) }) },
    inputs: node.inputs.map((binding): Input => {
      const producer = names.get(binding.node_id);
      return {
        file_name: binding.output.name,
        source: producer ? `${producer}.${binding.output.name}` : binding.output.name,
      };
    }),
    outputs: node.outputs.map((output) => ({ file_name: output.name, kind: output.kind })),
    assets: (node.assets ?? []).map((asset) => ({ file_name: asset.asset_name, asset_id: asset.asset_id })),
  };
}

export function fromDag(dag: Dag): Graph {
  const names = new Map(dag.nodes.map((node) => [node.id, node.name]));
  return { ...dag, node_count: dag.nodes.length, nodes: dag.nodes.map((node) => decodeNode(node, names)) };
}

export async function readGraph(path: string, options?: RequestInit): Promise<Graph> {
  return fromDag(await api<Dag>(path, options));
}

export async function readGraphPage(path: string, options?: RequestInit): Promise<Page<Graph>> {
  const page = await api<Page<Dag>>(path, options);
  return { ...page, items: page.items.map(fromDag) };
}

export async function readRunView(path: string, options?: RequestInit): Promise<RunView> {
  const { run, graph, node_runs } = await api<DagRunView>(path, options);
  const names = new Map(graph.nodes.map((node) => [node.id, node.name]));
  return { run, graph: fromDag(graph), node_runs: node_runs.map(([row, node]) => [row, decodeNode(node, names)]) };
}
