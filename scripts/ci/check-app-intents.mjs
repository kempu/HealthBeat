#!/usr/bin/env node
// Refuses an app whose App Intents text names Apple, before the upload spends a
// build number on it.
//
// App Store processing rejects such a build as ITMS-90626 ("Invalid Siri Support")
// AFTER `altool --validate-app` passed and the upload succeeded: Health Beat
// 1.1.1 (7) was lost that way to "your Apple Health data" in two intent
// descriptions. The text Apple reads is what Xcode compiled into each bundle's
// Metadata.appintents: titles, descriptions, categories, short titles and Siri
// phrases, all stored as `{ key, alternatives }` localized strings.
//
//   node check-app-intents.mjs <path/to/App.app>
//
// Checks the app and every embedded extension. Exits 1, naming each offending
// string, when any of them contains "apple" in any case.

import { readdirSync, readFileSync, statSync, existsSync } from 'node:fs';
import { join, relative } from 'node:path';
import { fileURLToPath } from 'node:url';

const FORBIDDEN = /apple/i;

/** Every user-facing string in an extract.actionsdata document, with where it sits. */
export function intentTexts(doc) {
  const found = [];
  const walk = (node, path) => {
    if (Array.isArray(node)) {
      node.forEach((item, i) => walk(item, `${path}[${i}]`));
      return;
    }
    if (!node || typeof node !== 'object') return;
    if (typeof node.key === 'string' && Array.isArray(node.alternatives)) {
      found.push({ path, text: node.key });
      node.alternatives.forEach((alt, i) => {
        if (typeof alt === 'string') found.push({ path: `${path}.alternatives[${i}]`, text: alt });
      });
    }
    for (const [k, v] of Object.entries(node)) walk(v, path ? `${path}.${k}` : k);
  };
  walk(doc, '');
  return found;
}

/** The strings among them that Apple refuses. */
export function forbiddenTexts(doc) {
  return intentTexts(doc).filter(({ text }) => FORBIDDEN.test(text));
}

/** The Siri corpus titles in root.ssu.yaml (`title: …` lines). */
export function ssuTitles(yaml) {
  return [...yaml.matchAll(/^\s*title:\s*(.+?)\s*$/gm)].map((m) => m[1]);
}

function metadataDirs(root) {
  const dirs = [];
  const visit = (dir) => {
    for (const name of readdirSync(dir)) {
      const full = join(dir, name);
      if (!statSync(full).isDirectory()) continue;
      if (name === 'Metadata.appintents') dirs.push(full);
      else visit(full);
    }
  };
  visit(root);
  return dirs;
}

function main(app) {
  if (!app || !existsSync(app)) {
    console.error(`check-app-intents: no app at '${app ?? ''}'.`);
    process.exit(2);
  }
  const problems = [];
  let checked = 0;
  for (const dir of metadataDirs(app)) {
    const where = relative(app, dir) || '.';
    const actions = join(dir, 'extract.actionsdata');
    if (existsSync(actions)) {
      const doc = JSON.parse(readFileSync(actions, 'utf8'));
      checked += intentTexts(doc).length;
      for (const { path, text } of forbiddenTexts(doc)) problems.push(`${where} ${path}: "${text}"`);
    }
    const ssu = join(dir, 'root.ssu.yaml');
    if (existsSync(ssu)) {
      for (const title of ssuTitles(readFileSync(ssu, 'utf8'))) {
        checked += 1;
        if (FORBIDDEN.test(title)) problems.push(`${where} root.ssu.yaml title: "${title}"`);
      }
    }
  }
  if (problems.length) {
    console.error(`App Intents text names Apple, which App Store processing refuses as ITMS-90626
after the upload. Reword these in the app's AppIntent / AppShortcutsProvider code:
  ${problems.join('\n  ')}`);
    process.exit(1);
  }
  console.log(`  App Intents text               ${checked} string(s), none names Apple`);
}

if (process.argv[1] === fileURLToPath(import.meta.url)) main(process.argv[2]);
