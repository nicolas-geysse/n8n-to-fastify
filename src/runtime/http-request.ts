import type { N8nItem } from './n8n-helper';
import { posix } from 'node:path';
import { createBinaryData } from './binary-data';

type RequestFormPart = { name: string } & ({ value: string } | { binaryProperty: string });

export function createResponseTimeout(timeout: unknown) {
  // Environment variables evaluate to strings before reaching the timeout helper.
  const numericTimeout = typeof timeout === 'string' && timeout.trim() ? Number(timeout) : timeout;
  const milliseconds = numericTimeout == null || numericTimeout === 0 ? 300_000 : numericTimeout;
  if (typeof milliseconds !== 'number' || !Number.isInteger(milliseconds) ||
      milliseconds < 0 || milliseconds > 2_147_483_647) {
    throw new Error('HTTP Request timeout must be a non-negative integer in milliseconds within the timer range');
  }

  const controller = new AbortController();
  let timer: ReturnType<typeof setTimeout> | undefined;
  return {
    start() {
      timer = setTimeout(() => {
        controller.abort(new Error('HTTP Request timed out after ' + milliseconds + ' ms'));
      }, milliseconds);
      return controller.signal;
    },
    clear() {
      clearTimeout(timer);
    },
  };
}

export function encodeJsonRequestBody(input: unknown): string {
  try {
    const body = JSON.stringify(typeof input === 'string' ? JSON.parse(input) : input);
    if (body !== undefined) return body;
  } catch {
    // The original error may include request data.
  }
  throw new Error('HTTP Request JSON body must be valid JSON');
}

export function parseRequestHeaders(input: unknown): Headers {
  try {
    const values: unknown = typeof input === 'string' ? JSON.parse(input) : input;
    if (!values || typeof values !== 'object' || Array.isArray(values)) {
      throw new Error('expected object');
    }
    const headers = new Headers();
    for (const [name, value] of Object.entries(values)) {
      const entries: unknown[] = Array.isArray(value) ? value : [value];
      for (const entry of entries) {
        if (typeof entry !== 'string' && typeof entry !== 'number' && typeof entry !== 'boolean') {
          throw new Error('expected scalar value');
        }
        headers.append(name, String(entry));
      }
    }
    return headers;
  } catch {
    throw new Error('HTTP Request JSON headers must be an object with valid header names and values');
  }
}

export async function fetchWithStatus(url: string, neverError: boolean, options: RequestInit): Promise<Response> {
  const response = await fetch(url, options);
  if (!response.ok && !neverError) {
    await response.body?.cancel().catch(() => {});
    throw new Error('HTTP Request failed with status ' + response.status);
  }
  return response;
}

export function createRequestForm(item: N8nItem, parts: RequestFormPart[]): FormData {
  const form = new FormData();
  for (const part of parts) {
    if (!part.name) throw new Error('HTTP Request multipart fields require a name');
    if ('value' in part) {
      form.append(part.name, part.value);
      continue;
    }

    const binary = item.binary?.[part.binaryProperty];
    if (!binary) throw new Error('HTTP Request multipart input is missing the configured binary field');
    if (binary.id) {
      throw new Error('HTTP Request multipart requires inline binary data rather than a storage reference');
    }
    const { data, fileName, mimeType } = binary;
    if (typeof data !== 'string' || data.length % 4 !== 0 || !/^[A-Za-z0-9+/]*={0,2}$/.test(data)) {
      throw new Error('HTTP Request multipart requires inline base64 binary data');
    }
    const blob = new Blob([Buffer.from(data, 'base64')], {
      type: typeof mimeType === 'string' && mimeType ? mimeType : 'application/octet-stream',
    });
    form.append(part.name, blob, typeof fileName === 'string' && fileName ? fileName : 'file');
  }
  return form;
}

function dispositionFileName(header: string | null): string | undefined {
  if (!header) return undefined;
  let filename: string | undefined;
  let extendedFilename: string | undefined;
  for (const [, key, quoted, token] of header.matchAll(/;\s*([\w*-]+)\s*=\s*(?:"((?:\\.|[^"\\])*)"|([^\s;,"]+))(?=\s*(?:;|$))/g)) {
    const parameter = key.toLowerCase();
    if (parameter === 'filename') filename = quoted === undefined ? token : quoted.replace(/\\(.)/g, '$1');
    if (parameter === 'filename*' && token) {
      const encoded = /^UTF-8'[^']*'(.*)$/i.exec(token)?.[1];
      if (encoded !== undefined) {
        try {
          extendedFilename = decodeURIComponent(encoded);
        } catch {
          // Use the regular filename when the extended value is malformed.
        }
      }
    }
  }
  const basename = posix.basename((extendedFilename || filename || '').replace(/\\/g, '/'));
  if (basename && basename !== '.' && basename !== '..' && !/[\u0000-\u001f\u007f]/.test(basename)) {
    return basename;
  }
}

export async function readFileResponse(
  response: Response,
  requestUrl: string,
  item: N8nItem,
  outputProperty: string,
  index: number,
  includeResponseMetadata = false,
): Promise<N8nItem> {
  const bytes = new Uint8Array(await response.arrayBuffer());
  const mimeType = response.headers.get('content-type')?.split(';', 1)[0].trim() || 'application/octet-stream';
  const headerFileName = dispositionFileName(response.headers.get('content-disposition'));
  const binary = createBinaryData(bytes, headerFileName ?? '', mimeType);
  const extension = binary.fileExtension;
  const urlFileName = new URL(requestUrl).pathname.split('/').at(-1) || undefined;
  // A custom MIME type can still carry a useful filename in the URL.
  const fileName = headerFileName ?? (extension && !urlFileName?.endsWith('.' + extension)
    ? `${outputProperty}.${extension}`
    : urlFileName);
  const fileExtension = extension ?? (fileName && (posix.extname(fileName).slice(1) || undefined));

  let json = item.json;
  if (includeResponseMetadata) {
    const headers = Object.fromEntries<string | string[]>(response.headers);
    const cookies = response.headers.getSetCookie();
    if (cookies.length > 0) headers['set-cookie'] = cookies;
    json = { headers, statusCode: response.status, statusMessage: response.statusText };
  }

  return {
    json,
    binary: { ...item.binary, [outputProperty]: { ...binary, fileName, fileExtension } },
    pairedItem: { item: index },
  };
}
