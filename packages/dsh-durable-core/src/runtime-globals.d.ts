declare class TextEncoder {
  encode(input?: string): Uint8Array;
}

declare class TextDecoder {
  constructor(label?: string, options?: { fatal?: boolean; ignoreBOM?: boolean });
  decode(input?: ArrayBufferView | ArrayBuffer): string;
}

declare interface AbortSignal {
  readonly aborted: boolean;
  readonly reason: unknown;
  throwIfAborted(): void;
  addEventListener(type: 'abort', listener: () => void, options?: { once?: boolean }): void;
  removeEventListener(type: 'abort', listener: () => void): void;
}

declare interface ReadableStreamDefaultReader<R = Uint8Array> {
  read(): Promise<{ done: true; value: undefined } | { done: false; value: R }>;
  cancel(reason?: unknown): Promise<void>;
  releaseLock(): void;
}

declare interface ReadableStream<R = Uint8Array> {
  cancel(reason?: unknown): Promise<void>;
  getReader(): ReadableStreamDefaultReader<R>;
}

declare interface Headers {
  get(name: string): string | null;
}

declare interface Response {
  readonly headers?: Headers;
  readonly body: ReadableStream<Uint8Array> | null;
  json(): Promise<unknown>;
}

declare const crypto: {
  randomUUID(): string;
};

declare function setTimeout(handler: () => void, timeout?: number): number;
declare function clearTimeout(id?: number): void;
