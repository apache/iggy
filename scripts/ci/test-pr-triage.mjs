// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { test } from 'node:test';
import { promisify } from 'node:util';
import { Script } from 'node:vm';

async function workflowScript(workflow, job, step) {
  const { stdout } = await promisify(execFile)('yq', [
    '-er', `.jobs.${job}.steps[] | select(.id == "${step}") | .with.script`,
    `.github/workflows/${workflow}.yml`,
  ]);
  return new Script(`(async () => { ${stdout} })()`);
}

const dispatch = await workflowScript('pr-triage-apply', 'apply', 'dispatch');
const unmark = await workflowScript('stale-prs-unmark-on-activity', 'unmark', 'unmark');

const REVIEW = 'S-waiting-on-review';
const AUTHOR = 'S-waiting-on-author';
const submitted = '2026-03-01T10:00:00Z';
const manual = {
  event: 'labeled', label: { name: REVIEW }, created_at: '2026-03-01T11:00:00Z',
  actor: { login: 'maintainer', type: 'User' },
};

async function applyReview(events, { label = REVIEW, body = '', state = 'CHANGES_REQUESTED' } = {}) {
  const writes = [];
  const review = {
    id: 1, submitted_at: submitted, state, body,
    user: { login: 'reviewer' }, author_association: 'MEMBER',
  };
  const issues = {
    listLabelsOnIssue: () => [{ name: label }, { name: 'bug' }],
    listEvents: () => events,
    listComments: () => [],
    setLabels: ({ labels }) => writes.push(['set', ...labels]),
    getLabel: () => ({ data: { name: 'pinned' } }),
    addLabels: ({ labels }) => writes.push(['add', ...labels]),
  };
  const pulls = {
    get: () => ({ data: { state: 'open', draft: false, user: { login: 'author' } } }),
    getReview: () => ({ data: review }),
    listReviews: () => [review],
    requestReviewers: ({ reviewers }) => writes.push(['request', ...reviewers]),
  };
  await dispatch.runInNewContext({
    github: { rest: { issues, pulls }, paginate: (method, params) => method(params) },
    context: { repo: { owner: 'apache', repo: 'iggy' } },
    process: { env: { PR_NUMBER: '42', REVIEW_ID: '1', TRIAGE_EVENT_NAME: 'pull_request_review' } },
    core: { info() {}, setOutput() {}, setFailed: assert.fail, warning: assert.fail },
  });
  return writes;
}

test('a late change request respects a manual switch and still applies independent commands', async () => {
  const events = [manual, { ...manual, event: 'unlabeled', label: { name: AUTHOR } }];
  const writes = await applyReview(events, { body: '/pin\n/request-review @alice' });
  assert.deepEqual(writes, [['add', 'pinned'], ['request', 'alice']]);
});

test('a delayed /ready in a review respects a manual move back to the author', async () => {
  const events = [{ ...manual, label: { name: AUTHOR } }];
  assert.deepEqual(await applyReview(events, { label: AUTHOR, body: '/ready', state: 'COMMENTED' }), []);
});

test('a delayed /author cannot restore a waiting label a maintainer removed', async () => {
  const events = [{ ...manual, event: 'unlabeled', label: { name: AUTHOR } }];
  assert.deepEqual(await applyReview(events, { body: '/author', state: 'COMMENTED' }), []);
});

test('an earlier manual choice, other labels and bot activity do not block a new review', async () => {
  const events = [
    { ...manual, created_at: '2026-03-01T09:00:00Z' },
    { ...manual, label: { name: 'pinned' } },
    { ...manual, actor: null },
    { ...manual, actor: { login: 'github-actions[bot]', type: 'Bot' } },
  ];
  assert.deepEqual(await applyReview(events), [['set', 'bug', AUTHOR]]);
});

function unmarkStale(labels, removeLabel) {
  const issues = { listLabelsOnIssue: () => labels.map(name => ({ name })), removeLabel };
  return unmark.runInNewContext({
    github: { rest: { issues }, paginate: (method, params) => method(params) },
    context: { repo: { owner: 'apache', repo: 'iggy' } },
    process: { env: { PR_NUMBER: '42' } },
  });
}

test('PR activity removes only S-stale and skips writes when it is absent', async () => {
  const writes = [];
  const remove = target => writes.push({ ...target });
  await unmarkStale(['bug', REVIEW, 'S-stale'], remove);
  await unmarkStale(['bug', REVIEW], remove);
  assert.deepEqual(writes, [{ owner: 'apache', repo: 'iggy', issue_number: 42, name: 'S-stale' }]);
});

test('stale removal tolerates concurrent reconciliation but reports permission errors', async () => {
  const fail = status => () => { throw Object.assign(new Error('remove label'), { status }); };
  await unmarkStale(['S-stale'], fail(404));
  await assert.rejects(unmarkStale(['S-stale'], fail(403)), { status: 403 });
});
