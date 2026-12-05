import jsTokens from 'js-tokens';
import type { N8nNode } from '../core-parser';


export function usesCodeItemMatching(node: N8nNode): boolean {
  const code = node.parameters?.jsCode;
  return node.type === 'n8n-nodes-base.code' && typeof code === 'string' && /\.\s*itemMatching\b/.test(code);
}

export function getCodeItemMatchingIssue(node: N8nNode): string | undefined {
  if (usesCodeItemMatching(node) && ((node.parameters?.language ?? 'javaScript') !== 'javaScript' ||
      (node.parameters?.mode ?? 'runOnceForAllItems') !== 'runOnceForAllItems')) {
    return 'Code itemMatching requires JavaScript and Run Once for All Items';
  }
}

export function isCodeNode(node: N8nNode): boolean {
  return node.type.includes('code') || node.type.includes('function');
}

export function usesCodeNodeLookups(node: N8nNode): boolean {
  if (!isCodeNode(node)) return false;
  const code = node.parameters?.jsCode || node.parameters?.functionCode;
  return typeof code === 'string' && /\$\s*\(/.test(code);
}

// Only serialize parameters of nodes that the Code body explicitly reads.
// Dynamic targets and computed parameters would require n8n's evaluator.
export function collectCodeNodeParams(
  node: N8nNode,
  nodesByName: ReadonlyMap<string, N8nNode>,
): Array<[string, string]> {
  const code = node.parameters?.jsCode || node.parameters?.functionCode;
  if (!usesCodeNodeLookups(node) || !code.includes('params')) return [];
  const tokens = [...jsTokens(code)].filter(token => ![
    'WhiteSpace', 'LineTerminatorSequence', 'SingleLineComment', 'MultiLineComment', 'HashbangComment',
  ].includes(token.type));
  const params = new Map<string, string>();
  for (const [index, token] of tokens.entries()) {
    const previous = tokens[index - 1]?.value;
    if (token.value !== '$' || tokens[index + 1]?.value !== '(' || previous === '.' || previous === '?.') continue;
    let depth = 1;
    let end = index + 2;
    for (; end < tokens.length; end++) {
      if (tokens[end].value === '(') depth++;
      if (tokens[end].value === ')' && --depth === 0) break;
    }
    const next = tokens[end + 1]?.value;
    const property = tokens[end + 2]?.value;
    const bracket = end + (next === '?.' ? 2 : 1);
    const key = tokens[bracket + 1]?.value;
    const bracketParams = tokens[bracket]?.value === '[' &&
      (key === '"params"' || key === "'params'") && tokens[bracket + 2]?.value === ']';
    if (!bracketParams && !((next === '.' || next === '?.') && property === 'params')) continue;

    const argument = tokens[index + 2];
    if (end !== index + 3 || argument?.type !== 'StringLiteral' || argument.value.includes('\\')) {
      throw new Error('Code node params require a literal node name');
    }
    const name = argument.value.slice(1, -1);
    const target = nodesByName.get(name);
    if (!target) continue; // Existing lookup error is deferred until the call is evaluated.
    const targetParams = target.parameters ?? {};
    if (hasComputedParams(targetParams)) throw new Error('Code node params require literal parameters');
    params.set(name, JSON.stringify(targetParams));
  }
  return [...params];
}

function hasComputedParams(value: unknown): boolean {
  if (typeof value === 'string') return value.startsWith('=');
  if (value === null || typeof value !== 'object') return false;
  return ('__rl' in value && value.__rl === true) || Object.values(value).some(hasComputedParams);
}

export function usesLegacyNodeReferences(node: N8nNode): boolean {
  if (!isCodeNode(node)) return false;
  const code = node.parameters?.jsCode || node.parameters?.functionCode;
  return typeof code === 'string' && /\$node\b/.test(code);
}

export function getLegacyNodeReferenceIssue(node: N8nNode): string | undefined {
  if (usesLegacyNodeReferences(node) && node.parameters?.mode === 'runOnceForEachItem') {
    return 'Code legacy $node references require Run Once for All Items';
  }
}

export function collectLegacyNodePorts(
  node: N8nNode,
  nodesByName: ReadonlyMap<string, N8nNode>,
): Array<[string, number]> {
  const upstream = new Map<string, number>();
  const queue = [node];
  const visited = new Set([node.name]);
  for (let index = 0; index < queue.length; index++) {
    const incoming = [...(queue[index].incomingConnections ?? [])];
    // n8n's lookup walks the nearest incoming paths in destination-port order.
    incoming.sort((a, b) => (a.inputIndex ?? 0) - (b.inputIndex ?? 0));
    for (const { sourceNode, outputIndex } of incoming) {
      if (visited.has(sourceNode)) continue;
      visited.add(sourceNode);
      upstream.set(sourceNode, outputIndex);
      const source = nodesByName.get(sourceNode);
      if (source) queue.push(source);
    }
  }
  return [...upstream];
}
