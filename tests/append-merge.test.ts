import { expect, test } from 'bun:test';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import path from 'node:path';
import type { N8nItem } from '../src/runtime/n8n-helper';
import { AppendBatches } from '../src/runtime/append-batches';
import { WorkflowContext } from '../src/runtime/workflow-context';

const code = (name: string, y: number, jsCode: string) => ({
  name, type: 'n8n-nodes-base.code', typeVersion: 2, position: [0, y],
  parameters: { jsCode },
});
const source = (name: string, y: number) => code(name, y, `return [{ json: { id: ${JSON.stringify(name)} } }];`);
const append = (name: string, y: number) => ({
  name, type: 'n8n-nodes-base.merge', typeVersion: 3.2, position: [300, y],
  parameters: { mode: 'append' },
});
const edge = (node: string, index = 0) => ({ node, type: 'main', index });
const output = (...targets: ReturnType<typeof edge>[]) => ({ main: [targets] });
const ids = (items: N8nItem[]) => items.map(item => item.json.id);

async function runWorkflow(nodes: object[], connections: Record<string, object>, executionOrder = 'v1') {
  const dir = mkdtempSync(path.join(tmpdir(), 'n2f-append-'));
  try {
    const input = path.join(dir, 'append.json');
    const compiledDir = path.join(dir, 'service');
    writeFileSync(input, JSON.stringify({ settings: { executionOrder }, nodes, connections }));
    const compiled = Bun.spawnSync([process.execPath, path.resolve('bin/cli.ts'), 'compile', input, '--out', compiledDir]);
    expect(compiled.exitCode).toBe(0);
    const { workflow_append } = await import(path.join(compiledDir, 'workflows', 'append.ts'));
    const { WorkflowContext } = await import(path.join(compiledDir, 'runtime', 'workflow-context.ts'));
    const completed: Array<{ node: string; items: number }> = [];
    const skipped: string[] = [];
    const context = new WorkflowContext((event: { status: string; nodeName: string; outputs?: Array<{ itemCount: number }> }) => {
      if (event.status === 'completed') {
        completed.push({ node: event.nodeName, items: event.outputs?.reduce((total, output) => total + output.itemCount, 0) ?? 0 });
      } else if (event.status === 'skipped') {
        skipped.push(event.nodeName);
      }
    });
    const result = await workflow_append(undefined, context);
    return { ...result, completed, skipped };
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
}

async function checkWorkflow(
  nodes: object[],
  connections: Record<string, object>,
  expected: string[][],
  executionOrder = 'v1',
) {
  const { items, context } = await runWorkflow([
    ...nodes,
    append('Append', 0),
    code('Inspect', 0, 'return [{ json: { ids: $input.all().map(item => item.json.id) } }];'),
  ], { ...connections, Append: output(edge('Inspect')) }, executionOrder);
  expect(context.getNodeOutputBatches('Append', 0).map(ids)).toEqual(expected);
  if (expected.length > 0) {
    expect(items.map((item: N8nItem) => item.json.ids)).toEqual(expected);
  } else {
    expect(context.hasExecutedNode('Inspect')).toBe(false);
  }
}

function route(name: string, y: number, condition: string) {
  return {
    name, type: 'n8n-nodes-base.if', typeVersion: 2.2, position: [0, y],
    parameters: { conditions: { conditions: [
      { leftValue: condition, operator: { type: 'boolean', operation: 'true' } },
    ] } },
  };
}

test.each(['true', 'false', 'skip'] as const)('Append drains the selected conditional path before an incomplete path (%s)', async scenario => {
  const requests: string[] = [];
  const server = Bun.serve({
    hostname: '127.0.0.1',
    port: 0,
    async fetch(request) {
      const { branch } = await request.json() as { branch: string };
      requests.push(branch);
      return Response.json({ received: true });
    },
  });
  const observe = (branch: string) => `
    await this.helpers.httpRequest({
      url: ${JSON.stringify(server.url.href)},
      method: "POST",
      body: { branch: ${JSON.stringify(branch)} },
      json: true,
    });
    return $input.all();
  `;
  try {
    const complete = scenario === 'true' ? 'true' : 'false';
    const partial = scenario === 'true' ? 'false' : 'true';
    const { completed, skipped } = await runWorkflow([
      code('Delivery', 0, `return [{ json: { skip: ${scenario === 'skip'}, selectTrue: ${scenario === 'true'} } }];`),
      route('Skip delivery', 0, '={{ $json.skip }}'),
      code('Observe skip', -100, 'return $input.all();'),
      route('Conditional fan-in', 0, '={{ $json.selectTrue }}'),
      source('False branch producer', 100),
      append('Join true', -100),
      append('Join false', 100),
      code('Observe true', -100, observe('true')),
      code('Observe false', 100, observe('false')),
    ], {
      Delivery: output(edge('Skip delivery')),
      'Skip delivery': { main: [[edge('Observe skip')], [edge('Conditional fan-in'), edge('Join true'), edge('Join false')]] },
      'Conditional fan-in': { main: [[edge('Join true', 1)], [edge('False branch producer')]] },
      'False branch producer': output(edge('Join false', 1)),
      'Join true': output(edge('Observe true')),
      'Join false': output(edge('Observe false')),
    });
    const relevant = completed.filter(({ node }: { node: string }) => /^(Join|Observe) /.test(node));
    if (scenario === 'skip') {
      expect(relevant).toEqual([{ node: 'Observe skip', items: 1 }]);
      expect(requests).toEqual([]);
      expect(skipped.filter(name => name.startsWith('Join ')).sort()).toEqual(['Join false', 'Join true']);
    } else {
      expect(relevant).toEqual([
        { node: 'Join ' + complete, items: 2 },
        { node: 'Observe ' + complete, items: 2 },
        { node: 'Join ' + partial, items: 1 },
        { node: 'Observe ' + partial, items: 1 },
      ]);
      expect(requests).toEqual([complete, partial]);
      expect(skipped.filter(name => name === 'Observe skip')).toEqual(['Observe skip']);
      expect(skipped.some(name => name.startsWith('Join '))).toBe(false);
    }
  } finally {
    server.stop(true);
  }
});

test('Append stops when pending runs only depend on each other', async () => {
  const context = new WorkflowContext();
  context.setNodeOutput('Delivery', [{ json: { id: 'independent' } }]);
  const runtime = new AppendBatches(context, new Map([
    ['Left', ['Right']],
    ['Right', ['Left']],
  ]));
  const delivery = { source: 'Delivery', output: 0, input: 0, priority: 0, fallback: 0 };
  const loopback = { output: 0, input: 1, priority: 0, fallback: 0 };
  const passes: boolean[] = [];
  await runtime.runPhases(async initial => {
    passes.push(initial);
    expect(runtime.append('Left', [delivery, { ...loopback, source: 'Right' }])).toEqual([]);
    expect(runtime.append('Right', [delivery, { ...loopback, source: 'Left' }])).toEqual([]);
  });
  expect(passes).toEqual([true]);
});

test.each([
  ['shared', 'v1', [['Base', 'Upper'], ['Lower']]],
  ['late', 'v1', [['Base', 'Upper'], ['Lower']]],
  ['empty', 'v1', [['Base', 'Upper']]],
  ['late', 'v0', [['Base', 'Upper', 'Lower']]],
] as const)('Append preserves separate downstream runs for %s input in %s', async (scenario, order, expected) => {
  const nodes = [
    source('Base', 0), source('Upper', 10),
    scenario === 'empty' ? code('Lower', 20, 'return [];') : source('Lower', 20),
  ];
  const connections: Record<string, object> = {
    Base: output(edge('Append'), edge('Lower'), edge('Upper')),
    Upper: output(edge('Append', 1)),
    Lower: output(edge('Append', 1)),
  };
  if (scenario === 'late') {
    nodes.push(code('Relay', 30, 'return $input.all();'));
    connections.Lower = output(edge('Relay'));
    connections.Relay = output(edge('Append', 1));
  }
  await checkWorkflow(nodes, connections, expected.map(batch => [...batch]), order);
});

test('Append groups batches from multiple producer runs by destination input', async () => {
  const nodes = [
    source('Start', 0), source('Top', 10), source('Bottom', 20),
    code('Left', 30, 'return [{ json: { id: "left " + $input.first().json.id } }];'),
    code('Right', 40, 'return [{ json: { id: "right " + $input.first().json.id } }];'),
  ];
  await checkWorkflow(nodes, {
    Start: output(edge('Bottom'), edge('Top')),
    Bottom: output(edge('Right'), edge('Left')),
    Top: output(edge('Right'), edge('Left')),
    Right: output(edge('Append', 1)),
    Left: output(edge('Append', 0)),
  }, [['left Top', 'right Top'], ['left Bottom', 'right Bottom']]);
});

test('Append does not combine repeated deliveries to the same input or replay empty workflow input', async () => {
  await checkWorkflow([source('Data', 0), code('Empty', 10, 'return [];')], {
    Data: output(edge('Empty'), edge('Append', 0), edge('Append', 0)),
    Empty: output(edge('Append', 1)),
  }, [['Data'], ['Data']]);

  await checkWorkflow([code('Empty', 0, 'return [];')], {
    Empty: output(edge('Append', 1)),
  }, []);
});

test('Append flushes each populated run when another input is an inactive branch', async () => {
  await checkWorkflow([
    source('Start', 0), source('First', 10), source('Second', 20),
    {
      name: 'Route', type: 'n8n-nodes-base.if', typeVersion: 2.2, position: [0, 30],
      parameters: {
        conditions: { conditions: [
          { leftValue: '={{ $json.id === "Start" }}', operator: { type: 'boolean', operation: 'true' } },
        ] },
      },
    },
  ], {
    Start: output(edge('Second'), edge('First'), edge('Route')),
    First: output(edge('Append')),
    Second: output(edge('Append')),
    Route: { main: [[], [edge('Append', 1)]] },
  }, [['First'], ['Second']]);
});

test('parallel partial Append nodes feed another Append in waiting order', async () => {
  await checkWorkflow([
    source('Start', 0), source('A', 10), source('B', 20), source('C', 30),
    code('Empty', 40, 'return [];'),
    append('First Merge', 10), append('Second Merge', 20),
  ], {
    Start: output(edge('A'), edge('B'), edge('C'), edge('Empty')),
    A: output(edge('First Merge')),
    B: output(edge('Second Merge')),
    C: output(edge('Append', 1)),
    Empty: output(edge('Second Merge', 1), edge('First Merge', 1)),
    'Second Merge': output(edge('Append')),
    'First Merge': output(edge('Append')),
  }, [['A', 'C'], ['B']]);
});

test('Append keeps a partial delivery ahead of its Combine by Position descendant', async () => {
  await checkWorkflow([
    source('Start', 0), source('PartialData', 10), source('Base', 20),
    code('Partner', 30, 'return [{ json: { partner: true } }];'),
    code('Empty', 40, 'return [];'),
    append('Partial', 10),
    {
      name: 'Combine', type: 'n8n-nodes-base.merge', typeVersion: 3.2, position: [400, 10],
      parameters: { mode: 'combine', combineBy: 'combineByPosition' },
    },
    code('Relay', 10, `
      return $input.all().map(({ json }) => ({
        json: { id: json.id === "PartialData" && json.partner ? "Combined" : "Unexpected" },
      }));
    `),
  ], {
    Start: output(edge('PartialData'), edge('Base'), edge('Partner'), edge('Empty')),
    PartialData: output(edge('Partial')),
    Empty: output(edge('Partial', 1)),
    Base: output(edge('Append', 1)),
    Partner: output(edge('Combine', 1)),
    Partial: output(edge('Append'), edge('Combine')),
    Combine: output(edge('Relay')),
    Relay: output(edge('Append')),
  }, [['PartialData', 'Base'], ['Combined']]);
});
