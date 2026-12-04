import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { spawnSync } from 'node:child_process';
import { readReleaseInputs, validateReleaseValues } from '../release-version.mjs';
import { checkVersionNotBehind, chooseBuildNumber } from '../resolve-build-number.mjs';

const root = fileURLToPath(new URL('../../../', import.meta.url));

test('Platform allocation wins over project configuration without normalization', () => {
  assert.deepEqual(readReleaseInputs({ release: true, projectPath: '/does/not/exist', env: {
    PC_RELEASE_VERSION: '1.0.20', PC_RELEASE_BUILD: '15',
  } }), { version: '1.0.20', build: '15', source: 'platform' });
});

test('release and partial allocations fail rather than falling back to code', () => {
  assert.throws(() => readReleaseInputs({ release: true, env: {} }), /require both/);
  for (const env of [
    { PC_RELEASE_VERSION: '1.0' }, { PC_RELEASE_BUILD: '1' },
    { PC_RELEASE_VERSION: '', PC_RELEASE_BUILD: '1' },
    { PC_RELEASE_VERSION: '1.0', PC_RELEASE_BUILD: '' },
  ]) assert.throws(() => readReleaseInputs({ env }));
});

test('rejects unresolved variables, injection, ambiguous versions and invalid build counters', () => {
  for (const version of ['$PC_RELEASE_VERSION', '$(touch injected)', '1.2.3\n', '1.2;echo hi', '01.2', '1.02', '1.2.3.4', '1.0-beta', ' 1.0']) {
    assert.throws(() => validateReleaseValues(version, '1'), /PC_RELEASE_VERSION/);
  }
  for (const build of ['0', '01', '-1', '1.2', '1e3', ' 1', '$PC_RELEASE_BUILD', '2100000001', '1\n']) {
    assert.throws(() => validateReleaseValues('1.0', build), /PC_RELEASE_BUILD/);
  }
  assert.deepEqual(validateReleaseValues('1.2.3', '2100000000'), { version: '1.2.3', build: '2100000000' });
});

test('local development reads consistent app and extension settings', () => {
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'hb-version-'));
  const projectPath = path.join(directory, 'project.pbxproj');
  try {
    fs.writeFileSync(projectPath, ' MARKETING_VERSION = 1.0;\n MARKETING_VERSION = "1.0";\n CURRENT_PROJECT_VERSION = 1;\n CURRENT_PROJECT_VERSION = "1";\n');
    assert.deepEqual(readReleaseInputs({ env: {}, projectPath }), { version: '1.0', build: '1', source: 'local' });
    fs.appendFileSync(projectPath, ' MARKETING_VERSION = 2.0;\n');
    assert.throws(() => readReleaseInputs({ env: {}, projectPath }), /consistent MARKETING_VERSION/);
  } finally { fs.rmSync(directory, { recursive: true, force: true }); }
});

test('shell entrypoints return only the allocated values and reject blank release input', () => {
  const env = { ...process.env, PC_RELEASE_VERSION: '1.0.1', PC_RELEASE_BUILD: '15' };
  for (const [script, expected] of [['read-version.sh', '1.0.1'], ['read-build-number.sh', '15']]) {
    const result = spawnSync('bash', [path.join(root, 'scripts/ci', script), '--release'], { env, encoding: 'utf8' });
    assert.equal(result.status, 0, result.stderr);
    assert.equal(result.stdout, expected);
  }
  const failed = spawnSync('bash', [path.join(root, 'scripts/ci/read-version.sh'), '--release'], {
    env: { ...env, PC_RELEASE_VERSION: '' }, encoding: 'utf8',
  });
  assert.notEqual(failed.status, 0);
  assert.equal(failed.stdout, '');
});

test('Apple conflicts reject the allocation and never invent a replacement build', () => {
  assert.equal(chooseBuildNumber(15, ['13', '14']), 15);
  assert.equal(chooseBuildNumber(1, []), 1);
  assert.throws(() => chooseBuildNumber(14, ['14']), /Platform Releases/);
  assert.throws(() => chooseBuildNumber(14, ['14.1']), /Platform Releases/);
  assert.throws(() => chooseBuildNumber(14, ['15']), /Platform Releases/);
});

test('iOS patcher stamps the exact allocation into app and widget Release only', () => {
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'hb-project-version-'));
  const project = path.join(directory, 'project.pbxproj');
  try {
    fs.copyFileSync(path.join(root, 'Health Beat.xcodeproj/project.pbxproj'), project);
    const result = spawnSync(process.execPath, [path.join(root, 'scripts/ci/patch-project-signing.mjs'),
      'TESTTEAM', 'Apple Distribution: Test', '1.0.1', '15', JSON.stringify({
        'ee.klemens.healthbeat': 'APP-PROFILE', 'ee.klemens.healthbeat.widgets': 'WIDGET-PROFILE',
      })], { env: { ...process.env, HB_PBXPROJ: project }, encoding: 'utf8' });
    assert.equal(result.status, 0, result.stderr);
    const text = fs.readFileSync(project, 'utf8');
    assert.equal([...text.matchAll(/MARKETING_VERSION = "1\.0\.1";/g)].length, 2);
    assert.equal([...text.matchAll(/CURRENT_PROJECT_VERSION = "15";/g)].length, 2);
    assert.equal([...text.matchAll(/MARKETING_VERSION = 1\.1;/g)].length, 2);
    assert.equal([...text.matchAll(/CURRENT_PROJECT_VERSION = 1;/g)].length, 2);
  } finally { fs.rmSync(directory, { recursive: true, force: true }); }
});

test('a version below one Apple already holds is refused before anything is built', () => {
  assert.equal(checkVersionNotBehind('1.1.1', ['1.0', '1.1', '1.1.0']), '1.1.1');
  assert.equal(checkVersionNotBehind('1.0.4', []), '1.0.4');
  assert.throws(() => checkVersionNotBehind('1.0.4', ['1.0.3', '1.1']), /already holds 1\.1\./);
  assert.throws(() => checkVersionNotBehind('1.1', ['1.1.1']), /Platform Releases/);
});
