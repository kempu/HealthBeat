import test from 'node:test';
import assert from 'node:assert/strict';
import { intentTexts, forbiddenTexts, ssuTitles } from '../check-app-intents.mjs';

const doc = (description) => ({
  actions: {
    SyncHealthDataIntent: {
      title: { alternatives: [], key: 'Sync Health Data' },
      descriptionMetadata: {
        categoryName: { title: { alternatives: [], key: 'Sync' } },
        descriptionText: { alternatives: [], key: description },
      },
    },
  },
  autoShortcuts: [{ phraseTemplates: [{ alternatives: ['Sync now with ${applicationName}'], key: 'Sync ${applicationName}' }] }],
});

test('collects every title, description, category and phrase, alternatives included', () => {
  const texts = intentTexts(doc('Sends new health data.')).map((t) => t.text);
  assert.deepEqual(texts.sort(), ['Sends new health data.', 'Sync', 'Sync ${applicationName}', 'Sync Health Data', 'Sync now with ${applicationName}'].sort());
});

test('Apple in any case is refused (ITMS-90626), and where it sits is named', () => {
  assert.deepEqual(forbiddenTexts(doc('Sends new health data.')), []);
  const bad = forbiddenTexts(doc('Runs an incremental sync of your Apple Health data.'));
  assert.equal(bad.length, 1);
  assert.match(bad[0].path, /SyncHealthDataIntent\.descriptionMetadata\.descriptionText/);
  assert.equal(forbiddenTexts(doc('your APPLE watch')).length, 1);
});

test('reads the Siri corpus titles', () => {
  assert.deepEqual(ssuTitles('    - metadata:\n        name: X_0\n        title: Sync Health Data\n'), ['Sync Health Data']);
});
