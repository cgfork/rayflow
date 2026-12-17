import { toDag } from '../src/graphApi';
import type { RunView } from '../src/types';

// A run fixture can override individual node details without changing its displayed graph.
export function encodeRunView(view: RunView) {
  const byId = new Map(view.graph.nodes.map((node) => [node.id, node]));
  for (const [, node] of view.node_runs) byId.set(node.id, node);
  const detail = toDag({ ...view.graph, nodes: [...byId.values()] });
  const nodes = new Map(detail.nodes.map((node) => [node.id, node]));
  return {
    run: view.run,
    graph: toDag(view.graph),
    node_runs: view.node_runs.map(([row, node]) => [row, nodes.get(node.id)]),
  };
}
