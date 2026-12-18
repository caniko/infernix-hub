import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { test } from 'node:test';

const workflow = JSON.parse(readFileSync(new URL(
  './fleetix-hub-humanize.json',
  import.meta.url,
), 'utf8'));
const [trigger, request, result] = workflow.nodes;
const evaluate = new Function('$json', '$', result.parameters.jsCode);
const sourceText = '  Original\r\ntext. \n';
const body = {
  humanized_text: 'Better 😀',
  judge_verified: true,
  fallback_paragraphs: [],
  paragraphs: [{ index: 0, status: 'rewritten' }],
};

function run(response, input = { text: sourceText }) {
  return evaluate(response, name => {
    assert.equal(name, trigger.name);
    return { item: { json: input } };
  }).json;
}

test('inactive internal workflow: only allowlisted fields reach the loopback API', () => {
  assert.equal(workflow.active, false);
  assert.equal(workflow.settings.executionOrder, 'v1');
  assert.equal(trigger.type, 'n8n-nodes-base.executeWorkflowTrigger');
  assert.equal(trigger.typeVersion, 1.1);
  for (const [from, to] of [[trigger, request], [request, result]]) {
    assert.deepEqual(workflow.connections[from.name].main, [[{ node: to.name, type: 'main', index: 0 }]]);
  }
  const params = request.parameters;
  assert.equal(params.method, 'POST');
  assert.equal(params.url, 'http://127.0.0.1:3000/api/v1/humanize');
  assert.equal(params.options.timeout, 240000);
  assert.equal(params.options.response.response.neverError, true);
  assert.equal(params.options.response.response.fullResponse, true);
  assert.equal(request.onError, 'continueRegularOutput');
  const requestBody = new Function('$json', `return (${params.jsonBody.slice(3, -2)});`);
  const input = { text: sourceText, locked_facts: ['example'], max_chars: 8, best_of_n: 2 };
  const sent = requestBody({ ...input, webhook_url: 'ignored', skip_judge: true });
  assert.deepEqual(JSON.parse(JSON.stringify(sent)), input);
  assert.deepEqual(JSON.parse(JSON.stringify(requestBody({ text: sourceText }))), { text: sourceText });
});

test('a verified 200 preserves metadata and counts Unicode code points', () => {
  assert.deepEqual(run({ statusCode: 200, body }, {
    text: sourceText, max_chars: 8, locked_facts: ['Better', '😀', '', null],
  }), {
    applied: true,
    source_text: sourceText,
    humanized_text: 'Better 😀',
    judge_verified: true,
    fallback_paragraphs: [],
    paragraphs: body.paragraphs,
    reason: null,
  });
});

test('any failed gate returns the exact original, including whitespace', () => {
  for (const [response, options, reason] of [
    [{ error: 'ETIMEDOUT' }, {}, 'request_failed'],
    [{ statusCode: 503, body }, {}, 'http_503'],
    [{ statusCode: 200, body: { ...body, judge_verified: false } }, {}, 'judge_unverified'],
    [{ statusCode: 200, body: { ...body, judge_verified: 'true' } }, {}, 'judge_unverified'],
    [{ statusCode: 200, body: { ...body, fallback_paragraphs: [0] } }, {}, 'fallback_paragraphs'],
    [{ statusCode: 200, body: { ...body, fallback_paragraphs: null } }, {}, 'invalid_response'],
    [{ statusCode: 200, body: { ...body, humanized_text: 42 } }, {}, 'invalid_response'],
    [{ statusCode: 200, body }, { max_chars: 7 }, 'max_chars_exceeded'],
    [{ statusCode: 200, body }, { max_chars: '8' }, 'invalid_input'],
  ]) {
    const output = run(response, { text: sourceText, ...options });
    assert.equal(output.applied, false, reason);
    assert.equal(output.reason, reason);
    assert.equal(output.source_text, sourceText, reason);
    assert.equal(output.humanized_text, sourceText, reason);
  }
});

test('missing or non-string input returns empty preview strings without diagnostics', () => {
  for (const input of [{}, { text: 42 }, { text: null }]) {
    const output = run({ statusCode: 200, body }, input);
    assert.equal(output.applied, false);
    assert.equal(output.reason, 'invalid_input');
    assert.equal(output.source_text, '');
    assert.equal(output.humanized_text, '');
    assert.equal(output.paragraphs, null);
  }
});

test('missing diagnostics and request errors return null paragraphs', () => {
  for (const response of [
    { statusCode: 200, body: { ...body, paragraphs: undefined } },
    { statusCode: 503, body },
    { error: 'ETIMEDOUT' },
  ]) {
    assert.equal(run(response).paragraphs, null);
  }
});

test('a verified rewrite is rejected if it drops a caller-supplied locked fact', () => {
  const output = run({ statusCode: 200, body }, {
    text: sourceText, locked_facts: ['Better', 'Original'],
  });
  assert.equal(output.applied, false);
  assert.equal(output.humanized_text, sourceText);
  assert.equal(output.reason, 'locked_fact_missing');
  assert.deepEqual(output.paragraphs, body.paragraphs);
});

test('invalid fallback paragraph indices reject the response and are not returned', () => {
  for (const fallback_paragraphs of [[0, -1], [0.5], ['0'], [null]]) {
    const output = run({ statusCode: 200, body: { ...body, fallback_paragraphs } });
    assert.equal(output.applied, false);
    assert.equal(output.humanized_text, sourceText);
    assert.equal(output.reason, 'invalid_response');
    assert.deepEqual(output.fallback_paragraphs, []);
    assert.equal(output.paragraphs, null);
  }
});
