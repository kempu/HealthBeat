// patch-project-signing.mjs — put the release's signing, entitlements and version
// settings into the Xcode project, scoped to EACH TARGET THAT SHIPS and to the
// Release configuration only, before xcodebuild archives it.
//
//   node scripts/ci/patch-project-signing.mjs <team> <identity> <version> <build> <profile-map-json>
//
// WHY NOT ON THE xcodebuild COMMAND LINE, which is the obvious way and is wrong
// for a reason that has nothing to do with taste. A build setting passed as
// `xcodebuild FOO=bar` is applied to EVERY TARGET IN THE BUILD GRAPH — and this
// archive contains two targets that must NOT be signed the same way. The app is
// ee.klemens.healthbeat and the widget is ee.klemens.healthbeat.widgets; they have
// separate App IDs at Apple and therefore separate provisioning profiles. One
// PROVISIONING_PROFILE_SPECIFIER on the command line hands the app's profile to
// the widget too, and the export then fails naming a mismatch it cannot fix,
// after a full archive. An .xcconfig has exactly the same reach, and so does
// setting it on the project rather than on the target.
//
// So the settings go where they can be scoped — each target's own Release
// XCBuildConfiguration — and xcodebuild is then called with NO setting overrides
// at all.
//
// RELEASE ONLY. Debug is left exactly as it is, so opening the project in Xcode
// and pressing Run still works with automatic signing and a development identity.
// Nothing here is meant to reach a developer's machine.
//
// KEYS ARE REPLACED, NOT APPENDED. The project already declares CODE_SIGN_STYLE,
// MARKETING_VERSION and CURRENT_PROJECT_VERSION on both targets. Appending would
// leave two of each in one dictionary and rely on the parser preferring the last.
//
// THE ENTITLEMENTS ARE THE TRACKED ONES. Health Beat declares nothing that differs
// between a development and a release build (no push environment, no App Attest
// environment), so the app signs with the file its target already names and
// build-ios.sh reads the entitlements back out of the signed app.
//
// The build machine's checkout is reset with `git reset --hard` before every run,
// so this edit never accumulates and never reaches a commit.
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const [team, identity, version, buildNumber, profileMapJson] = process.argv.slice(2);
const ROOT = path.join(path.dirname(fileURLToPath(import.meta.url)), '..', '..');
const PBXPROJ =
  process.env.HB_PBXPROJ || path.join(ROOT, 'Health Beat.xcodeproj', 'project.pbxproj');

const BUNDLE_ID = process.env.HB_BUNDLE_ID || 'ee.klemens.healthbeat';

if (!team || !identity || !version || !buildNumber || !profileMapJson) {
  console.error(
    'usage: patch-project-signing.mjs <team> <identity> <version> <build> <profile-map-json>'
  );
  process.exit(1);
}

const die = (msg) => {
  console.error(`\npatch-project-signing: ${msg}\n`);
  process.exit(1);
};

let profileMap;
try {
  profileMap = JSON.parse(profileMapJson);
} catch (err) {
  die(`the profile map is not JSON (${err.message}): ${profileMapJson}`);
}
if (!profileMap[BUNDLE_ID]) {
  die(
    `the profile map carries no entry for the app itself (${BUNDLE_ID}); it has: ` +
      `${Object.keys(profileMap).join(', ')}`
  );
}

let src;
try {
  src = fs.readFileSync(PBXPROJ, 'utf8');
} catch {
  die(`cannot read ${PBXPROJ}.`);
}

// ── the smallest .pbxproj reader that can find one dictionary ────────────────
// A .pbxproj is an OpenStep plist. Brace matching is enough to find the extent of
// a `buildSettings = { … }` dictionary, PROVIDED quoted strings and comments are
// skipped: a value like "@executable_path/Frameworks" holds no braces, but
// nothing guarantees the next one added will not. Arrays use parentheses, which
// do not participate.
function matchBrace(text, openIndex) {
  let depth = 0;
  for (let i = openIndex; i < text.length; i++) {
    const c = text[i];
    if (c === '"') {
      i++;
      while (i < text.length && text[i] !== '"') {
        if (text[i] === '\\') i++;
        i++;
      }
      continue;
    }
    if (c === '/' && text[i + 1] === '*') {
      const end = text.indexOf('*/', i + 2);
      if (end === -1) break;
      i = end + 1;
      continue;
    }
    if (c === '{') depth++;
    else if (c === '}') {
      depth--;
      if (depth === 0) return i;
    }
  }
  return -1;
}

// Every XCBuildConfiguration in the file, as { settingsStart, settingsEnd, name }.
function buildConfigurations(text) {
  const out = [];
  const isaRe = /isa\s*=\s*XCBuildConfiguration\s*;/g;
  let m;
  while ((m = isaRe.exec(text)) !== null) {
    const bsIdx = text.indexOf('buildSettings', m.index);
    if (bsIdx === -1) continue;
    const open = text.indexOf('{', bsIdx);
    if (open === -1) continue;
    const close = matchBrace(text, open);
    if (close === -1) continue;
    // `name = Release;` sits after the dictionary, inside the same object.
    const tail = text.slice(close, close + 400);
    const nameMatch = tail.match(/name\s*=\s*"?([A-Za-z0-9_ .-]+)"?\s*;/);
    out.push({
      settingsStart: open + 1,
      settingsEnd: close,
      name: nameMatch ? nameMatch[1].trim() : null,
    });
  }
  return out;
}

const readSetting = (body, key) => {
  const m = body.match(new RegExp(`^[ \\t]*${key}[ \\t]*=[ \\t]*"?([^";\\n]+)"?[ \\t]*;`, 'm'));
  return m ? m[1].trim() : null;
};

// Keys this script owns. Any of them already present in a patched block is
// removed before the new values go in.
const MANAGED = [
  'CODE_SIGN_STYLE',
  'CODE_SIGN_IDENTITY',
  'PROVISIONING_PROFILE_SPECIFIER',
  'PROVISIONING_PROFILE',
  'DEVELOPMENT_TEAM',
  'MARKETING_VERSION',
  'CURRENT_PROJECT_VERSION',
];

// A .pbxproj value may be written bare only if it is alphanumeric-ish; quoting is
// always valid, so everything this writes is quoted and nothing has to reason
// about which characters a SHA-1, a UUID or a path happens to contain.
const q = (v) => `"${String(v).replace(/["\\]/g, '\\$&')}"`;

const configs = buildConfigurations(src);
if (!configs.length) die(`${PBXPROJ} declares no XCBuildConfiguration — is this a real project?`);

// Work from the LAST block to the first, so an edit never moves an offset that
// has not been visited yet.
const targets = [];
for (const [identifier, uuid] of Object.entries(profileMap)) {
  const hits = configs.filter((c) => {
    if (c.name !== 'Release') return false;
    const body = src.slice(c.settingsStart, c.settingsEnd);
    return readSetting(body, 'PRODUCT_BUNDLE_IDENTIFIER') === identifier;
  });
  if (hits.length === 0) {
    const declared = [
      ...new Set(
        configs
          .map((c) => readSetting(src.slice(c.settingsStart, c.settingsEnd), 'PRODUCT_BUNDLE_IDENTIFIER'))
          .filter(Boolean)
      ),
    ];
    die(
      `${PBXPROJ} has no Release configuration whose PRODUCT_BUNDLE_IDENTIFIER is\n` +
        `  ${identifier}, but a profile was minted for it. The project declares: ` +
        `${declared.join(', ') || '(none)'}`
    );
  }
  if (hits.length > 1) {
    die(
      `${PBXPROJ} declares ${identifier} on ${hits.length} Release configurations;\n` +
        `  refusing to guess which one ships.`
    );
  }
  targets.push({ identifier, uuid, config: hits[0] });
}
targets.sort((a, b) => b.config.settingsStart - a.config.settingsStart);

const applied = [];
for (const { identifier, uuid, config } of targets) {
  const body = src.slice(config.settingsStart, config.settingsEnd);
  const lines = body.split('\n');
  const indent =
    (lines.find((l) => /^[ \t]+\S/.test(l)) ?? '\t\t\t\t').match(/^[ \t]*/)[0];

  const kept = lines.filter((line) => {
    const key = line.match(/^[ \t]*"?([A-Za-z0-9_[\]=*.\-]+)"?[ \t]*=/);
    return !(key && MANAGED.includes(key[1]));
  });

  const added = [
    `${indent}CODE_SIGN_STYLE = ${q('Manual')};`,
    `${indent}CODE_SIGN_IDENTITY = ${q(identity)};`,
    `${indent}PROVISIONING_PROFILE_SPECIFIER = ${q(uuid)};`,
    `${indent}DEVELOPMENT_TEAM = ${q(team)};`,
    `${indent}MARKETING_VERSION = ${q(version)};`,
    `${indent}CURRENT_PROJECT_VERSION = ${q(buildNumber)};`,
  ];

  // Keep the block's trailing newline + closing indentation intact by inserting
  // before the last (whitespace-only) line where there is one.
  const tailIdx = kept.length && kept[kept.length - 1].trim() === '' ? kept.length - 1 : kept.length;
  kept.splice(tailIdx, 0, ...added);

  src = src.slice(0, config.settingsStart) + kept.join('\n') + src.slice(config.settingsEnd);
  applied.push({ identifier, uuid });
}

fs.writeFileSync(PBXPROJ, src);

// ── prove it, by re-reading the file that was just written ───────────────────
// A patcher that reports success on a file it did not actually change is the
// failure this whole script exists to prevent, and it is invisible until the
// export.
const after = fs.readFileSync(PBXPROJ, 'utf8');
for (const { identifier, uuid } of targets) {
  const hit = buildConfigurations(after).find((c) => {
    if (c.name !== 'Release') return false;
    const body = after.slice(c.settingsStart, c.settingsEnd);
    return readSetting(body, 'PRODUCT_BUNDLE_IDENTIFIER') === identifier;
  });
  if (!hit) die(`after writing, ${identifier} has no Release configuration. The file is damaged.`);
  const body = after.slice(hit.settingsStart, hit.settingsEnd);
  const expect = {
    CODE_SIGN_STYLE: 'Manual',
    CODE_SIGN_IDENTITY: identity,
    PROVISIONING_PROFILE_SPECIFIER: uuid,
    DEVELOPMENT_TEAM: team,
    MARKETING_VERSION: version,
    CURRENT_PROJECT_VERSION: buildNumber,
  };
  for (const [key, want] of Object.entries(expect)) {
    const got = readSetting(body, key);
    if (got !== want) {
      die(`after writing, ${identifier} Release has ${key}='${got}', expected '${want}'.`);
    }
  }
}

console.error(`patched ${path.relative(ROOT, PBXPROJ)} for ${applied.length} Release target(s):`);
for (const { identifier, uuid } of [...applied].reverse()) {
  console.error(`  ${identifier}  profile ${uuid}`);
}
console.error(`  identity ${identity}, team ${team}, version ${version} (${buildNumber})`);
