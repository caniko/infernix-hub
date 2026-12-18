import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { test } from 'node:test';
import { fileURLToPath } from 'node:url';

const dir = dirname(fileURLToPath(import.meta.url));
const claim = JSON.parse(readFileSync(join(dir, 'fleetix-hub-claim.json'), 'utf8'));
const AsyncFunction = Object.getPrototypeOf(async function () {}).constructor;

function findNode(name) {
  const node = claim.nodes.find((entry) => entry.name === name);
  assert.ok(node, `missing node ${name}`);
  return node;
}

async function runCodeNode(name, input, helpers) {
  const code = findNode(name).parameters.jsCode;
  const requireFn = (mod) => {
    if (mod === 'crypto') return { createHash };
    throw new Error(`unexpected require(${mod})`);
  };
  const [output] = await new AsyncFunction('$input', 'helpers', 'require', code)(
    { first: () => input, all: () => [input] },
    helpers,
    requireFn,
  );
  return output;
}

function baseRequest(overrides = {}) {
  return {
    version: 1,
    idempotency_key: 'release-attempt-1',
    account_id: 'acc-1',
    text: 'hello world',
    platform_settings: {},
    media: [],
    reply_to: null,
    ...overrides,
  };
}

test('Parse Request passes binary property name "request" to getBinaryDataBuffer', async () => {
  const payload = Buffer.from(JSON.stringify(baseRequest()), 'utf8');
  const calls = [];
  const helpers = {
    async getBinaryDataBuffer(index, propertyName) {
      calls.push([index, propertyName]);
      assert.equal(typeof propertyName, 'string');
      assert.equal(propertyName, 'request');
      return payload;
    },
  };
  const output = await runCodeNode(
    'Parse Request',
    {
      json: { platform: 'mastodon' },
      binary: { request: { bytes: payload.length, mimeType: 'application/json' } },
    },
    helpers,
  );
  assert.deepEqual(calls, [[0, 'request']]);
  assert.equal(output.json.error, undefined);
  assert.deepEqual(output.json.request.platform_settings, {});
});

test('Parse Request normalizes null or omitted platform_settings to {} and rejects non-objects', async () => {
  const helpers = { getBinaryDataBuffer: async () => Buffer.alloc(0) };
  for (const platformSettings of [null, undefined]) {
    const req = baseRequest();
    if (platformSettings === undefined) {
      delete req.platform_settings;
    } else {
      req.platform_settings = null;
    }
    const output = await runCodeNode(
      'Parse Request',
      { json: { platform: 'bluesky', request: req } },
      helpers,
    );
    assert.equal(output.json.error, undefined);
    assert.deepEqual(output.json.request.platform_settings, {});
  }

  for (const bad of [[], 'string', 42, true]) {
    const output = await runCodeNode(
      'Parse Request',
      { json: { platform: 'bluesky', request: baseRequest({ platform_settings: bad }) } },
      helpers,
    );
    assert.equal(output.json.error, 'invalid_request');
    assert.equal(output.json.status, 400);
  }
});

test('Verify Media passes binary property name string to getBinaryDataBuffer and verifies sha256', async () => {
  const bytes = Buffer.from([0xde, 0xad, 0xbe, 0xef]);
  const digest = createHash('sha256').update(bytes).digest('hex');
  const calls = [];
  const helpers = {
    async getBinaryDataBuffer(index, propertyName) {
      calls.push([index, propertyName]);
      assert.equal(typeof propertyName, 'string');
      assert.equal(propertyName, 'media_0');
      return bytes;
    },
  };
  const output = await runCodeNode(
    'Verify Media',
    {
      json: {
        platform: 'bluesky',
        request: baseRequest({
          media: [{ part: 'media_0', sha256: digest, mime: 'image/png' }],
        }),
      },
      binary: { media_0: { mimeType: 'image/png', data: bytes.toString('base64') } },
    },
    helpers,
  );
  assert.deepEqual(calls, [[0, 'media_0']]);
  assert.equal(output.json.media_verified, true);
  assert.deepEqual(output.json.media_sizes, { media_0: bytes.length });
});
