/**
 * Fetch-based Server-Sent Events (SSE) Client
 *
 * Consumes POST (or any HTTP method) SSE streams with custom headers
 * using the native Fetch API and ReadableStream, following the HTML Living Standard
 * EventSource parsing rules.
 */

// ============================================================================
// Types & Interfaces
// ============================================================================

/** Represents a single parsed Server-Sent Event frame. */
export interface SSEMessage {
  /** The event ID (if provided via the `id:` field). */
  id?: string;
  /** The event type (defaults to "message" if `event:` is omitted). */
  event: string;
  /** The concatenated payload from one or more `data:` lines. */
  data: string;
  /** Optional reconnection time in milliseconds (from the `retry:` field). */
  retry?: number;
}

/** Configuration options for the Fetch SSE client. */
export interface FetchSSEOptions {
  /** HTTP method (defaults to "POST"). */
  method?: 'GET' | 'POST' | 'PUT' | 'PATCH' | 'DELETE';
  /** Custom HTTP headers (e.g., Authorization, Content-Type). */
  headers?: Record<string, string>;
  /** Request body (serialized JSON string, FormData, etc.). */
  body?: BodyInit | null;
  /** Optional AbortSignal to cancel the stream and stop reconnecting. */
  signal?: AbortSignal;
  /** Whether to automatically reconnect on transient network errors (defaults to false for POST). */
  reconnect?: boolean;
  /** Initial reconnection delay in milliseconds (defaults to 3000ms). */
  retryDelayMs?: number;
  /** Maximum number of reconnection attempts (defaults to 3). */
  maxRetries?: number;
  /** Invoked when the HTTP connection is established and headers are validated. */
  onOpen?: (response: Response) => void | Promise<void>;
  /** Invoked for each parsed SSE event frame. */
  onMessage: (message: SSEMessage) => void;
  /** Invoked when an error occurs (network failure, non-2xx status, or stream error). */
  onError?: (error: Error) => void;
  /** Invoked when the stream finishes cleanly or is permanently closed. */
  onClose?: () => void;
}

// ============================================================================
// SSE Stream Parser
// ============================================================================

/**
 * Stateful parser that converts arbitrary text chunks from a ReadableStream
 * into discrete SSEMessage objects according to the WHATWG SSE specification.
 */
class SSEParser {
  private buffer = '';
  private eventType = 'message';
  private dataLines: string[] = [];
  private lastEventId: string | undefined;
  private retryMs: number | undefined;

  constructor(
    private readonly onMessage: (msg: SSEMessage) => void,
    private readonly onRetryChange?: (retryMs: number) => void,
    private readonly onLastEventIdChange?: (id: string) => void
  ) {}

  /**
   * Feeds a newly decoded text chunk into the parser and dispatches
   * any complete SSE frames found.
   */
  public feed(chunk: string): void {
    this.buffer += chunk;

    // Split on CRLF, LF, or CR, keeping the final incomplete line in the buffer
    const lines = this.buffer.split(/\r\n|\n|\r/);
    this.buffer = lines.pop() ?? '';

    for (const line of lines) {
      this.processLine(line);
    }
  }

  /**
   * Flushes any trailing buffered data when the stream closes cleanly.
   */
  public flush(): void {
    if (this.buffer.length > 0) {
      this.processLine(this.buffer);
      this.buffer = '';
    }
    this.dispatchEvent();
  }

  /**
   * Processes a single line according to the SSE wire format.
   */
  private processLine(line: string): void {
    // An empty line marks the end of an event block
    if (line === '') {
      this.dispatchEvent();
      return;
    }

    // Lines beginning with a colon are comments (commonly used as keep-alive heartbeats)
    if (line.startsWith(':')) {
      return;
    }

    // Split on the first colon into field name and value
    const colonIndex = line.indexOf(':');
    let field: string;
    let value: string;

    if (colonIndex === -1) {
      field = line;
      value = '';
    } else {
      field = line.slice(0, colonIndex);
      value = line.slice(colonIndex + 1);
      // Per spec, strip a single leading space after the colon if present
      if (value.startsWith(' ')) {
        value = value.slice(1);
      }
    }

    switch (field) {
      case 'data':
        this.dataLines.push(value);
        break;
      case 'event':
        this.eventType = value || 'message';
        break;
      case 'id':
        // Per spec, ignore IDs containing the NULL character
        if (!value.includes('\0')) {
          this.lastEventId = value;
          this.onLastEventIdChange?.(value);
        }
        break;
      case 'retry': {
        // Per spec, only accept strings consisting purely of ASCII digits
        if (/^\d+$/.test(value)) {
          const parsedRetry = Number.parseInt(value, 10);
          this.retryMs = parsedRetry;
          this.onRetryChange?.(parsedRetry);
        }
        break;
      }
      default:
        // Unknown fields are ignored per the SSE specification
        break;
    }
  }

  /**
   * Emits the accumulated event if it contains at least one `data:` line,
   * then resets per-event buffers.
   */
  private dispatchEvent(): void {
    if (this.dataLines.length === 0) {
      // Reset event type even if no data was present
      this.eventType = 'message';
      return;
    }

    this.onMessage({
      id: this.lastEventId,
      event: this.eventType,
      data: this.dataLines.join('\n'),
      retry: this.retryMs,
    });

    // Reset per-event state (note: lastEventId persists across events)
    this.eventType = 'message';
    this.dataLines = [];
  }
}

// ============================================================================
// Core Fetch SSE Consumer
// ============================================================================

/**
 * Utility helper to wait for a delay while respecting an optional AbortSignal.
 */
function sleepWithAbort(ms: number, signal?: AbortSignal): Promise<void> {
  return new Promise((resolve, reject) => {
    if (signal?.aborted) {
      reject(new DOMException('Aborted', 'AbortError'));
      return;
    }

    const onAbort = () => {
      clearTimeout(timer);
      reject(new DOMException('Aborted', 'AbortError'));
    };

    const timer = setTimeout(() => {
      signal?.removeEventListener('abort', onAbort);
      resolve();
    }, ms);

    signal?.addEventListener('abort', onAbort, { once: true });
  });
}

/**
 * Connects to a Server-Sent Events endpoint using the Fetch API and
 * reads the response body as a ReadableStream.
 *
 * @param url - The target SSE endpoint URL.
 * @param options - Request configuration and event callbacks.
 */
export async function fetchSSE(
  url: string,
  options: FetchSSEOptions
): Promise<void> {
  const {
    method = 'POST',
    headers = {},
    body = null,
    signal,
    reconnect = false,
    maxRetries = 3,
    onOpen,
    onMessage,
    onError,
    onClose,
  } = options;

  let currentRetryDelay = options.retryDelayMs ?? 3000;
  let lastEventId: string | undefined;
  let attempt = 0;

  while (true) {
    try {
      // Build request headers, ensuring Accept: text/event-stream is set
      const requestHeaders = new Headers(headers);
      if (!requestHeaders.has('Accept')) {
        requestHeaders.set('Accept', 'text/event-stream');
      }
      if (lastEventId) {
        requestHeaders.set('Last-Event-ID', lastEventId);
      }

      const response = await fetch(url, {
        method,
        headers: requestHeaders,
        body,
        signal,
        // Prevent browsers/proxies from serving cached stream responses
        cache: 'no-store',
      });

      // Validate HTTP status
      if (!response.ok) {
        const errorText = await response.text().catch(() => '');
        throw new Error(
          `SSE request failed with status ${response.status} ${response.statusText}` +
            (errorText ? `: ${errorText}` : '')
        );
      }

      // Validate Content-Type header
      const contentType = response.headers.get('content-type') ?? '';
      if (!contentType.toLowerCase().includes('text/event-stream')) {
        throw new Error(
          `Expected "text/event-stream" Content-Type, but received "${contentType || 'none'}"`
        );
      }

      if (!response.body) {
        throw new Error('ReadableStream not supported or response body is null.');
      }

      // Reset retry counter upon a successful connection
      attempt = 0;
      await onOpen?.(response);

      // Set up the ReadableStream reader and streaming UTF-8 TextDecoder
      const reader = response.body.getReader();
      const decoder = new TextDecoder('utf-8');
      const parser = new SSEParser(
        onMessage,
        (newRetry) => {
          currentRetryDelay = newRetry;
        },
        (newId) => {
          lastEventId = newId;
        }
      );

      try {
        while (true) {
          const { done, value } = await reader.read();

          if (done) {
            // Flush any final multi-byte UTF-8 characters and remaining buffer
            const trailing = decoder.decode();
            if (trailing) {
              parser.feed(trailing);
            }
            parser.flush();
            break;
          }

          // `{ stream: true }` ensures multi-byte UTF-8 characters split across
          // chunk boundaries are decoded properly without corruption
          const chunk = decoder.decode(value, { stream: true });
          parser.feed(chunk);
        }
      } finally {
        // Always release the stream lock when exiting the read loop
        reader.releaseLock();
      }

      // Stream completed normally
      onClose?.();
      return;
    } catch (err: unknown) {
      const error = err instanceof Error ? err : new Error(String(err));

      // Treat user-initiated cancellation as a clean shutdown
      if (signal?.aborted || error.name === 'AbortError') {
        onClose?.();
        return;
      }

      onError?.(error);

      // Reconnect if enabled and retry budget has not been exceeded
      if (reconnect && attempt < maxRetries) {
        attempt += 1;
        try {
          await sleepWithAbort(currentRetryDelay, signal);
          continue;
        } catch {
          // Aborted while waiting to reconnect
          onClose?.();
          return;
        }
      }

      onClose?.();
      throw error;
    }
  }
}

// ============================================================================
// Usage Example: Streaming an Authenticated POST Endpoint (e.g., AI Chat API)
// ============================================================================

interface ChatTokenPayload {
  token: string;
  finishReason?: 'stop' | 'length' | null;
}

/**
 * Example demonstrating how to stream JSON-encoded SSE events from a POST
 * endpoint with an Authorization header and an AbortController timeout.
 */
export async function streamChatCompletion(
  prompt: string,
  apiKey: string
): Promise<void> {
  const controller = new AbortController();

  // Example: Automatically abort if the stream runs longer than 60 seconds
  const timeoutId = setTimeout(() => controller.abort(), 60_000);

  try {
    await fetchSSE('https://api.example.com/v1/chat/stream', {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${apiKey}`,
        'X-Client-Version': '1.0.0',
      },
      body: JSON.stringify({
        model: 'example-model',
        prompt,
        stream: true,
      }),
      signal: controller.signal,
      reconnect: false, // Typically false for non-idempotent POST requests
      onOpen: (response) => {
        console.log('SSE stream opened. Status:', response.status);
      },
      onMessage: (message) => {
        // Handle conventional stream termination sentinel
        if (message.data === '[DONE]') {
          controller.abort();
          return;
        }

        // Handle custom named events (e.g., `event: metadata`)
        if (message.event === 'metadata') {
          console.log('Metadata received:', message.data);
          return;
        }

        // Parse standard `data:` JSON payloads
        try {
          const payload = JSON.parse(message.data) as ChatTokenPayload;
          if (payload.token) {
            process.stdout?.write?.(payload.token) ?? console.log(payload.token);
          }
        } catch (parseErr) {
          console.warn('Received non-JSON event payload:', message.data, parseErr);
        }
      },
      onError: (err) => {
        console.error('SSE stream error:', err.message);
      },
      onClose: () => {
        console.log('\nSSE stream closed.');
      },
    });
  } finally {
    clearTimeout(timeoutId);
  }
}