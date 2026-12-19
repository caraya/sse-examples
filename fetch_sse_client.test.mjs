import assert from 'node:assert/strict';
import { test } from 'node:test';
import { fetchSSE, streamChatCompletion } from './fetch_sse_client_typescript.ts';

async function readEvents(t, chunks) {
  const encoder = new TextEncoder();
  t.mock.method(globalThis, 'fetch', async () => new Response(
    new ReadableStream({
      start(controller) {
        for (const chunk of chunks) controller.enqueue(encoder.encode(chunk));
        controller.close();
      },
    }),
    { headers: { 'content-type': 'text/event-stream' } }
  ));
  const events = [];
  await fetchSSE('https://example.test/events', {
    onMessage: (event) => events.push(event.data),
  });
  return events;
}

test('preserves multiline events when CRLF is split between chunks', async (t) => {
  const events = await readEvents(t, ['data: first\r', '\ndata: second\r\n\r\n']);
  assert.deepEqual(events, ['first\nsecond']);
});

test('discards an event without a terminating blank line at EOF', async (t) => {
  const events = await readEvents(t, ['data: complete\n\ndata: incomplete\n']);
  assert.deepEqual(events, ['complete']);
});

test('dispatches events terminated by split CRLF or standalone CR', async (t) => {
  const cases = [
    ['data: first\r', '\n\r', '\n'],
    ['data: first\r', 'data: second\r', '\r'],
    ['data: first\r', '', '\n\r', '\n'],
  ];
  const expected = [['first'], ['first\nsecond'], ['first']];
  for (let i = 0; i < cases.length; i++) {
    assert.deepEqual(await readEvents(t, cases[i]), expected[i]);
  }
});

test('discards unfinished data with or without a final line ending', async (t) => {
  for (const chunk of ['data: partial', 'data: partial\n', 'data: partial\r']) {
    assert.deepEqual(await readEvents(t, [chunk]), []);
  }
});

test('usage example logs tokens without a Node process global', async (t) => {
  const logs = [];
  const warnings = [];
  const body = new TextEncoder().encode('data: {"token":"hello"}\n\n');
  t.mock.method(globalThis, 'fetch', async () => new Response(body, {
    headers: { 'content-type': 'text/event-stream' },
  }));
  t.mock.method(console, 'log', (...args) => logs.push(args));
  t.mock.method(console, 'warn', (...args) => warnings.push(args));
  const originalProcess = globalThis.process;
  try {
    globalThis.process = undefined;
    await streamChatCompletion('test', 'test-key');
  } finally {
    globalThis.process = originalProcess;
  }
  assert.ok(logs.some((args) => args[0] === 'hello'));
  assert.deepEqual(warnings, []);
});
