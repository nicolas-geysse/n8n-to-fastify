import { expect, test } from 'bun:test';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import path from 'node:path';

async function compileFixture(value: number | string, expression: string, check: (result: ReturnType<typeof Bun.spawnSync>, output: string) => Promise<void>) {
  const root = mkdtempSync(path.join(tmpdir(), 'n2f-code-params-'));
  try {
    const input = path.join(root, 'params.json');
    const output = path.join(root, 'service');
    const node = (name: string, type: string, typeVersion: number, parameters: object) =>
      ({ name, type: 'n8n-nodes-base.' + type, typeVersion, parameters });
    const trigger = (name: string) => node(name, 'rabbitmqTrigger', 1, { queue: name });
    writeFileSync(input, JSON.stringify({
      nodes: [
        trigger('read-config'), trigger('apply-config'),
        node('Settings A', 'set', 3.4, { assignments: { assignments: [
          { name: 'configured', type: 'number', value },
        ] } }),
        node('Read configuration', 'code', 2, { jsCode: expression }),
      ],
      connections: {
        'read-config': { main: [[{ node: 'Read configuration', type: 'main', index: 0 }]] },
        'apply-config': { main: [[{ node: 'Settings A', type: 'main', index: 0 }]] },
      },
    }));
    const result = Bun.spawnSync([
      process.execPath, '--env-file=/dev/null', path.resolve('bin/cli.ts'),
      'compile', input, '--out', output, '--strict',
    ]);
    await check(result, output);
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
}

test.each([6, 17])('Code reads literal source parameters when the referenced node is skipped (%i)', async value => {
  await compileFixture(value, [
    "const params = $('Settings A').params;",
    'const own = Object.getOwnPropertyDescriptor(params, "assignments");',
    "const result = own.value.assignments[0].value;",
    "params.assignments.assignments[0].value = 99;",
    'const fresh = $("Settings A")?.["params"].assignments.assignments[0].value;',
    "return [{ json: { result, fresh, executed: $('Settings A').isExecuted } }];",
  ].join('\n'), async (result, output) => {
    expect(result.stderr.toString()).toBe('');
    expect(result.exitCode).toBe(0);
    const { workflow_params } = await import(path.join(output, 'workflows', 'params.ts'));
    const { context } = await workflow_params([{ json: {} }], undefined, 'read-config');
    expect(context.getNode('Read configuration').first()?.json).toEqual({ result: value, fresh: value, executed: false });
  });
});

test('strict compile rejects computed parameters and dynamic node references', async () => {
  for (const [value, expression, error] of [
    ['={{ $json.value }}', "return $('Settings A').params;", 'literal parameters'],
    [6, 'return $($json.name).params;', 'literal node name'],
  ] as const) {
    await compileFixture(value, expression, async result => {
      expect(result.exitCode).not.toBe(0);
      expect(result.stderr.toString()).toContain(error);
    });
  }
});
