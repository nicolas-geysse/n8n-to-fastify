import { randomUUID } from 'node:crypto';
import { WorkflowStopError } from './stop-and-error';

export interface TraceNode {
  workflowId: string;
  nodeId: string;
  nodeName: string;
}

interface TraceOutput {
  port: number;
  itemCount: number;
}

interface TraceMetadata {
  schemaVersion: 1;
  executionId: string;
  sequence: number;
  timestamp: string;
}

export type NodeTraceEvent = TraceNode & TraceMetadata & { type: 'workflow.node' } & (
  | { status: 'started' | 'skipped' }
  | { status: 'error'; durationMs: number }
  | { status: 'completed'; durationMs: number; outputs: TraceOutput[] }
);

export type NodeTraceSink = (event: NodeTraceEvent) => void | Promise<void>;
export type WorkflowExecutionTraceEvent = TraceMetadata & {
  type: 'workflow.execution';
  workflowId: string;
} & (
  | { status: 'started' }
  | { status: 'completed'; durationMs: number }
  | { status: 'error'; durationMs: number; errorCode: WorkflowErrorCode }
);

export type WorkflowTraceEvent = NodeTraceEvent | WorkflowExecutionTraceEvent;
export type WorkflowTraceSink = (event: WorkflowTraceEvent) => void | Promise<void>;

const runtimeErrorCodes = ['ECONNREFUSED', 'ECONNRESET', 'ENOTFOUND', 'ETIMEDOUT'] as const;
type WorkflowErrorCode = (typeof runtimeErrorCodes)[number] | 'OCR_PROVIDERS_EXHAUSTED'
  | 'WORKFLOW_STOP' | 'TYPE_ERROR' | 'REFERENCE_ERROR' | 'SYNTAX_ERROR' | 'RANGE_ERROR'
  | 'TIMEOUT_ERROR' | 'ABORT_ERROR' | 'WORKFLOW_ERROR';

function classifyError(error: unknown): WorkflowErrorCode {
  try {
    if (error instanceof WorkflowStopError) {
      return error.message === 'OCR_PROVIDERS_EXHAUSTED' ? 'OCR_PROVIDERS_EXHAUSTED' : 'WORKFLOW_STOP';
    }
    if (error instanceof Error) {
      const code = (error as NodeJS.ErrnoException).code;
      const causeCode = (error.cause as NodeJS.ErrnoException | undefined)?.code;
      const runtimeCode = runtimeErrorCodes.find(known => known === code || known === causeCode);
      if (runtimeCode) return runtimeCode;
      switch (error.name) {
        case 'TypeError': return 'TYPE_ERROR';
        case 'ReferenceError': return 'REFERENCE_ERROR';
        case 'SyntaxError': return 'SYNTAX_ERROR';
        case 'RangeError': return 'RANGE_ERROR';
        case 'TimeoutError': return 'TIMEOUT_ERROR';
        case 'AbortError': return 'ABORT_ERROR';
      }
    }
  } catch {
    // Error properties can be user-defined getters.
  }
  return 'WORKFLOW_ERROR';
}

export class WorkflowTrace {
  private executionId = randomUUID();
  private sequence = 0;
  private executionActive = false;
  private activeNode?: { name: string; outputs: Map<number, number> };

  constructor(private readonly sink: WorkflowTraceSink) {}

  public startExecution(workflowId: string): ((status: 'completed' | 'error', error?: unknown) => void) | undefined {
    // A subworkflow shares the current context and execution with its caller.
    if (this.executionActive) return;
    if (this.sequence > 0) this.executionId = randomUUID();
    this.sequence = 0;
    this.executionActive = true;
    const metadata = { type: 'workflow.execution' as const, workflowId };
    const start = performance.now();
    this.emit({ ...metadata, ...this.nextEvent(), status: 'started' });
    return (status, error) => {
      const durationMs = performance.now() - start;
      const terminal = { ...metadata, ...this.nextEvent(), durationMs };
      this.emit(status === 'error'
        ? { ...terminal, status, errorCode: classifyError(error) }
        : { ...terminal, status });
      this.executionActive = false;
    };
  }

  public startNode(node: TraceNode): (status: 'completed' | 'error') => void {
    const previous = this.activeNode;
    const current = { name: node.nodeName, outputs: new Map<number, number>() };
    this.activeNode = current;
    const metadata = this.metadata(node);
    const start = performance.now();
    this.emit({ ...metadata, ...this.nextEvent(), status: 'started' });

    return status => {
      this.activeNode = previous;
      const durationMs = performance.now() - start;
      if (status === 'completed') {
        const outputs = Array.from(current.outputs, ([port, itemCount]) => ({ port, itemCount }));
        this.emit({ ...metadata, ...this.nextEvent(), status, durationMs, outputs });
      } else {
        this.emit({ ...metadata, ...this.nextEvent(), status, durationMs });
      }
    };
  }

  public skipNode(node: TraceNode): void {
    this.emit({ ...this.metadata(node), ...this.nextEvent(), status: 'skipped' });
  }

  public recordOutput(nodeName: string, port: number, itemCount: number): void {
    if (this.activeNode?.name === nodeName) {
      this.activeNode.outputs.set(port, itemCount);
    }
  }

  private metadata(node: TraceNode) {
    return {
      type: 'workflow.node' as const,
      workflowId: node.workflowId,
      nodeId: node.nodeId,
      nodeName: node.nodeName,
    };
  }

  private nextEvent(): TraceMetadata {
    return {
      schemaVersion: 1,
      executionId: this.executionId,
      sequence: ++this.sequence,
      timestamp: new Date().toISOString(),
    };
  }

  private emit(event: WorkflowTraceEvent): void {
    try {
      // A logging sink can fail independently of the workflow.
      void Promise.resolve(this.sink(event)).catch(() => {});
    } catch {}
  }
}
