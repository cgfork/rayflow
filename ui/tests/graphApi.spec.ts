import { expect, test } from '@playwright/test';
import { createGraph, createNode } from '../src/graph';
import { fromDag, toDag } from '../src/graphApi';

test('the editor round-trips core DAG bindings and execution settings', () => {
  const graph = createGraph('workflow');
  const producer = graph.nodes[0];
  const consumer = createNode('consumer');
  producer.outputs = [{ file_name: 'result.txt', kind: 'File' }];
  consumer.inputs = [{ file_name: 'result.txt', source: 'start.result.txt' }];
  consumer.settings.resource.cpu_cores = 2;
  consumer.settings.overrides = { large: { annotation_match: 'annotations.size == "large"', timeout: '2m' } };
  graph.nodes.push(consumer);
  graph.edges.push([producer.id, consumer.id]);

  const dag = toDag(graph);
  expect(dag.nodes[1].inputs).toEqual([{ node_id: producer.id, output: { name: 'result.txt', kind: 'File' } }]);
  expect(dag.nodes[1].settings?.config).toMatchObject({ cpu_millicores: 2000, timeout: '30s' });
  expect(dag.nodes[1].settings?.config).toEqual({
    image: '', cpu_millicores: 2000, memory_bytes: 268435456, gpu_memory_bytes: null, timeout: '30s',
  });
  const edit = fromDag(dag);
  expect(edit.nodes[1].inputs).toEqual(consumer.inputs);
  expect(edit.nodes[1].settings.overrides?.large?.timeout).toBe('2m');
});
