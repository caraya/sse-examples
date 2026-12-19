import assert from 'node:assert/strict';
import { spawn, spawnSync } from 'node:child_process';
import { test } from 'node:test';

async function startServer(t, { preload, onOutput, env = {} } = {}) {
  const args = ['--import', 'tsx'];
  if (preload) args.push('--import', preload);
  args.push('fastify_sse_server_typescript.ts');
  const server = spawn(process.execPath, args, {
    env: { ...process.env, API_TOKEN: 'test-secret', PORT: '0', ...env },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  t.after(() => server.kill());

  const port = await new Promise((resolve, reject) => {
    let output = '';
    const timer = setTimeout(() => reject(new Error(`Server did not start: ${output}`)), 10_000);
    server.on('error', (error) => {
      clearTimeout(timer);
      reject(error);
    });
    server.on('exit', (code) => {
      clearTimeout(timer);
      reject(new Error(`Server exited (${code}): ${output}`));
    });
    const onData = (chunk) => {
      output += chunk;
      onOutput?.(output);
      const match = output.match(/Server listening at http:\/\/(?:127\.0\.0\.1|0\.0\.0\.0):(\d+)/);
      if (match) {
        clearTimeout(timer);
        resolve(match[1]);
      }
    };
    server.stdout.on('data', onData);
    server.stderr.on('data', onData);
  });
  return `http://127.0.0.1:${port}/v1/chat/stream`;
}

async function waitFor(promise, message) {
  let timer;
  try {
    await Promise.race([
      promise,
      new Promise((_, reject) => {
        timer = setTimeout(() => reject(new Error(message)), 2_000);
      }),
    ]);
  } finally {
    clearTimeout(timer);
  }
}

test('rejects a bearer token that does not match the configured API key', async (t) => {
  const url = await startServer(t);
  const response = await fetch(url, {
    method: 'POST',
    headers: {
      authorization: 'Bearer wrong-token',
      'content-type': 'application/json',
    },
    body: JSON.stringify({ prompt: 'hello' }),
  });

  assert.equal(response.status, 401);
  assert.equal(response.headers.get('www-authenticate'), 'Bearer');
});

test('rejects missing and malformed authorization headers', async (t) => {
  const url = await startServer(t);
  for (const authorization of [undefined, 'Bearer', 'Bearer ', 'Basic test-secret', 'Bearer test-secret extra']) {
    const headers = { 'content-type': 'application/json' };
    if (authorization !== undefined) headers.authorization = authorization;
    const response = await fetch(url, {
      method: 'POST',
      headers,
      body: JSON.stringify({ prompt: 'hello' }),
    });
    assert.equal(response.status, 401, `authorization: ${authorization}`);
    assert.equal(response.headers.get('www-authenticate'), 'Bearer');
  }
});

test('streams events for a valid API key', async (t) => {
  const url = await startServer(t);
  const response = await fetch(url, {
    method: 'POST',
    headers: {
      authorization: 'bearer test-secret',
      'content-type': 'application/json',
      'last-event-id': '6',
      origin: 'https://example.com',
    },
    body: JSON.stringify({ prompt: 'hello' }),
  });
  assert.equal(response.status, 200);
  assert.match(response.headers.get('content-type'), /^text\/event-stream/);
  assert.equal(response.headers.get('access-control-allow-origin'), 'https://example.com');
  const body = await response.text();
  assert.match(body, /event: metadata/);
  assert.match(body, /id: 7/);
  assert.match(body, /data: \[DONE\]/);
});

test('fails to start without a valid API key', () => {
  for (const token of [undefined, '', 'contains spaces']) {
    const env = { ...process.env };
    if (token === undefined) delete env.API_TOKEN;
    else env.API_TOKEN = token;
    const result = spawnSync(process.execPath, ['--import', 'tsx', 'fastify_sse_server_typescript.ts'], {
      env,
      encoding: 'utf8',
      timeout: 10_000,
    });

    assert.equal(result.status, 1);
    assert.match(result.stderr, /API_TOKEN must be a non-empty bearer token/);
  }
});

test('stops waiting for drain when the response closes', { timeout: 7_000 }, async (t) => {
  let backpressureReached;
  let handlerFinished;
  const backpressure = new Promise((resolve) => { backpressureReached = resolve; });
  const finished = new Promise((resolve) => { handlerFinished = resolve; });
  const url = await startServer(t, {
    preload: './fastify_sse_backpressure_fixture.mjs',
    env: { TEST_DRAIN: '0' },
    onOutput(output) {
      if (output.includes('TEST_BACKPRESSURE')) backpressureReached();
      if (output.includes('TEST_HANDLER_FINISHED')) handlerFinished();
    },
  });
  const response = await fetch(url, {
    method: 'POST',
    headers: {
      authorization: 'Bearer test-secret',
      'content-type': 'application/json',
    },
    body: JSON.stringify({ prompt: 'hello' }),
  });
  assert.equal(response.status, 200);
  await waitFor(backpressure, 'Backpressure was not reached');
  await response.body.cancel();
  await waitFor(finished, 'Handler remained blocked after response closed');
});

test('continues streaming after the response drains', async (t) => {
  let backpressureReached = false;
  const url = await startServer(t, {
    preload: './fastify_sse_backpressure_fixture.mjs',
    env: { TEST_DRAIN: '1' },
    onOutput(output) {
      if (output.includes('TEST_BACKPRESSURE')) backpressureReached = true;
    },
  });
  const response = await fetch(url, {
    method: 'POST',
    headers: {
      authorization: 'Bearer test-secret',
      'content-type': 'application/json',
      'last-event-id': '6',
    },
    body: JSON.stringify({ prompt: 'hello' }),
  });
  assert.equal(response.status, 200);
  assert.match(await response.text(), /data: \[DONE\]/);
  assert.equal(backpressureReached, true);
});
