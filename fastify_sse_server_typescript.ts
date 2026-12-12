/**
 * Fastify Server-Sent Events (SSE) Server
 *
 * Implements `POST /v1/chat/stream` to pair with the Fetch + ReadableStream SSE client.
 * Demonstrates response hijacking (`reply.hijack()`), CORS header preservation,
 * spec-compliant SSE framing, keep-alive heartbeats, backpressure handling,
 * `Last-Event-ID` resumption, and disconnect cleanup.
 *
 * Dependencies:
 *   npm install fastify @fastify/cors
 *   npm install -D typescript @types/node tsx
 *
 * Run locally:
 *   npx tsx sse-fastify-server.ts
 *
 * Test with curl:
 *   curl -N -X POST http://localhost:3000/v1/chat/stream \
 *     -H "Content-Type: application/json" \
 *     -H "Authorization: Bearer dev-token" \
 *     -d '{"model":"example-model","prompt":"hello SSE"}'
 */

import Fastify, { FastifyReply, FastifyRequest } from 'fastify';
import cors from '@fastify/cors';

// ============================================================================
// Types & SSE Formatting Utilities
// ============================================================================

interface ChatStreamBody {
  model: string;
  prompt: string;
  stream?: boolean;
}

interface SSEFrame {
  id?: string;
  event?: string;
  data: string | Record<string, unknown>;
  retry?: number;
}

/**
 * Formats an SSE frame according to the HTML Living Standard.
 * Multi-line strings are split into consecutive `data:` lines.
 */
function formatSSE(frame: SSEFrame): string {
  const lines: string[] = [];

  if (frame.id !== undefined) {
    lines.push(`id: ${frame.id}`);
  }
  if (frame.event !== undefined) {
    lines.push(`event: ${frame.event}`);
  }
  if (frame.retry !== undefined) {
    lines.push(`retry: ${frame.retry}`);
  }

  const rawData =
    typeof frame.data === 'string' ? frame.data : JSON.stringify(frame.data);

  for (const dataLine of rawData.split(/\r\n|\n|\r/)) {
    lines.push(`data: ${dataLine}`);
  }

  return `${lines.join('\n')}\n\n`;
}

/**
 * Helper to wait for a delay while respecting an AbortSignal.
 */
function delay(ms: number, signal: AbortSignal): Promise<void> {
  return new Promise((resolve, reject) => {
    if (signal.aborted) {
      reject(new Error('Aborted'));
      return;
    }

    const onAbort = () => {
      clearTimeout(timer);
      reject(new Error('Aborted'));
    };

    const timer = setTimeout(() => {
      signal.removeEventListener('abort', onAbort);
      resolve();
    }, ms);

    signal.addEventListener('abort', onAbort, { once: true });
  });
}

// ============================================================================
// Fastify Server Setup
// ============================================================================

const app = Fastify({ logger: true });

// Enable CORS for browser-based Fetch SSE clients
await app.register(cors, {
  origin: true,
  methods: ['GET', 'POST', 'OPTIONS'],
  allowedHeaders: [
    'Content-Type',
    'Authorization',
    'Accept',
    'Last-Event-ID',
    'X-Client-Version',
  ],
});

/**
 * POST /v1/chat/stream
 *
 * Authenticates the caller, hijacks the Fastify reply to stream SSE frames,
 * emits a `metadata` event, streams token payloads, sends periodic keep-alive
 * heartbeats, and terminates with `[DONE]`.
 */
app.post<{ Body: ChatStreamBody }>(
  '/v1/chat/stream',
  async (
    request: FastifyRequest<{ Body: ChatStreamBody }>,
    reply: FastifyReply
  ) => {
    // 1. Authenticate via Authorization header before starting the stream
    const authHeader = request.headers.authorization;
    if (!authHeader || !authHeader.startsWith('Bearer ')) {
      return reply.code(401).send({ error: 'Missing or invalid Bearer token' });
    }

    const { model = 'example-model', prompt } = request.body ?? {};
    if (!prompt || typeof prompt !== 'string') {
      return reply.code(400).send({ error: 'Field "prompt" is required' });
    }

    // Read optional Last-Event-ID header for resumable streams
    const lastEventIdHeader = request.headers['last-event-id'];
    const resumeAfterIndex =
      typeof lastEventIdHeader === 'string' && /^\d+$/.test(lastEventIdHeader)
        ? Number.parseInt(lastEventIdHeader, 10)
        : 0;

    // 2. Hijack the response so Fastify does not close it automatically.
    // Note: Because hijack() bypasses Fastify's onSend hooks, copy any
    // headers set by plugins (like @fastify/cors) onto the raw response.
    reply.hijack();

    const corsHeaders = reply.getHeaders();
    const rawHeaders: Record<string, string | number | readonly string[]> = {};
    for (const [key, value] of Object.entries(corsHeaders)) {
      if (value !== undefined) {
        rawHeaders[key] = value;
      }
    }

    reply.raw.writeHead(200, {
      ...rawHeaders,
      'Content-Type': 'text/event-stream; charset=utf-8',
      'Cache-Control': 'no-cache, no-transform',
      Connection: 'keep-alive',
      'X-Accel-Buffering': 'no', // Disable Nginx proxy buffering
    });

    // Helper to safely write to the raw stream
    const send = (chunk: string): boolean => {
      if (reply.raw.writableEnded || reply.raw.destroyed) {
        return false;
      }
      return reply.raw.write(chunk);
    };

    // 3. Track client disconnects using an AbortController
    const abortController = new AbortController();
    const { signal } = abortController;

    const cleanup = () => {
      if (!abortController.signal.aborted) {
        abortController.abort();
      }
      clearInterval(heartbeatTimer);
    };

    request.raw.on('close', () => {
      request.log.info('Client disconnected from SSE stream');
      cleanup();
    });

    // 4. Send periodic keep-alive comments every 15 seconds
    const heartbeatTimer = setInterval(() => {
      send(': keep-alive\n\n');
    }, 15_000);

    try {
      // Emit a custom named `metadata` event first
      send(
        formatSSE({
          event: 'metadata',
          retry: 3000,
          data: {
            requestId: request.id,
            model,
            startedAt: new Date().toISOString(),
          },
        })
      );

      // Simulate token-by-token generation
      const tokens = [
        'Server-Sent ',
        'Events ',
        'over ',
        'Fastify ',
        'work ',
        'great ',
        `for "${prompt.slice(0, 32)}"!`,
      ];

      for (let i = 0; i < tokens.length; i++) {
        const eventId = i + 1;

        // Skip events already received by the client if reconnecting
        if (eventId <= resumeAfterIndex) {
          continue;
        }

        await delay(150, signal);

        const isLast = i === tokens.length - 1;
        const ok = send(
          formatSSE({
            id: String(eventId),
            data: {
              token: tokens[i],
              finishReason: isLast ? 'stop' : null,
            },
          })
        );

        if (!ok && !reply.raw.writableEnded) {
          // Respect Node.js backpressure if the client socket buffer is full
          await new Promise<void>((resolve) =>
            reply.raw.once('drain', resolve)
          );
        }
      }

      // 5. Send the conventional termination sentinel expected by the client
      send(formatSSE({ data: '[DONE]' }));
    } catch (err) {
      // Ignore abort errors caused by normal client disconnect
      if (!signal.aborted) {
        request.log.error({ err }, 'Error while streaming SSE response');
        send(
          formatSSE({
            event: 'error',
            data: { message: 'Internal stream error' },
          })
        );
      }
    } finally {
      cleanup();
      if (!reply.raw.writableEnded) {
        reply.raw.end();
      }
    }
  }
);

// Start the server
const port = Number(process.env.PORT ?? 3000);
await app.listen({ port, host: '0.0.0.0' });