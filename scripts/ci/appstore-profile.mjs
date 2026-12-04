// appstore-profile.mjs — make sure this machine can sign an App Store archive of
// Health Beat, and report WHICH identity and WHICH profiles to sign it with.
//
//   node scripts/ci/appstore-profile.mjs <out.env> [project.pbxproj]
//
// WHY MANUAL SIGNING. Xcode's automatic signing resolves the team through its
// OWN ACCOUNT CACHE, and a build machine has no Apple ID signed into Xcode. With
// nothing to resolve, xcodebuild falls back to whatever profile is already cached
// on disk, signs the archive `Apple Development`, and prints ** ARCHIVE SUCCEEDED **.
// Only the export fails, and it fails with a message about the export options
// rather than about signing. So the profiles are fetched from the API here,
// installed, and named explicitly to each shipping target before the archive.
//
// WHICH CERTIFICATE. The team holds several Apple Distribution certificates and
// only some of them have their PRIVATE key on this machine — a certificate
// without its key signs nothing. So rather than guessing, this reads the local
// keychain's codesigning identities, reads the team's certificates from the API,
// and intersects them on the SHA-1 of the DER. The archive is then signed with a
// key that is actually present.
//
// TWO BUNDLES, NOT ONE. The Health Beat archive embeds the widget extension
// (ee.klemens.healthbeat.widgets), which is a bundle with its own
// identifier, so Apple issues a profile PER App ID. A missing one is not a
// warning; the export dies naming a mismatch it cannot fix, after a full archive.
//
// The list is READ OUT OF THE XCODE PROJECT rather than written here, so a target
// added later is provisioned by the build that adds it. The APP's own id comes
// from HB_BUNDLE_ID rather than from the file, so a project that has drifted
// onto a stale identifier is a missing profile — loudly — rather than a silent
// release under the wrong id.
//
// WHAT THE PROFILE HAS TO CARRY. Health Beat's entitlements are not empty: the app
// uses HealthKit (with background delivery and clinical health records) and
// iCloud (CloudDocuments plus the key-value store). Those are granted by the
// PROFILE, not by the entitlements file, so the App ID must have the capabilities
// enabled at Apple or the archive fails with "doesn't include the … entitlement".
// A profile minted before a capability was enabled lacks it for ever, so one that
// does not grant REQUIRED_ENTITLEMENTS is replaced, and a fresh one that still
// does not stops the run naming the capability. This script does not turn
// capabilities on: doing that silently would change what a shipped binary is
// allowed to do.
//
// Writes KEY=value lines to the path given as argv[2] for build-ios.sh to source.
import { execFileSync } from 'node:child_process';
import crypto from 'node:crypto';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { asc, ascAll, ascToken } from './asc-api.mjs';

const BUNDLE_ID = process.env.HB_BUNDLE_ID || 'ee.klemens.healthbeat';
const TEAM_ID = process.env.HB_TEAM_ID || 'MDR86YLBVY';
const APP_NAME = process.env.HB_APP_NAME || 'Health Beat';
const PROFILE_NAME = process.env.HB_PROFILE_NAME || 'Health Beat App Store';
const OUT = process.argv[2];
const ROOT = path.join(path.dirname(fileURLToPath(import.meta.url)), '..', '..');
const PBXPROJ =
  process.argv[3] ||
  process.env.HB_PBXPROJ ||
  path.join(ROOT, 'Health Beat.xcodeproj', 'project.pbxproj');

const die = (msg) => {
  console.error(`\nappstore-profile: ${msg}\n`);
  process.exit(1);
};

// ── what can sign on THIS machine ────────────────────────────────────────────
function localSigningIdentities() {
  let out = '';
  try {
    out = execFileSync('security', ['find-identity', '-v', '-p', 'codesigning'], {
      encoding: 'utf8',
    });
  } catch {
    return new Map();
  }
  const found = new Map();
  for (const line of out.split('\n')) {
    const m = line.match(/^\s*\d+\)\s+([0-9A-F]{40})\s+"(.+)"\s*$/i);
    if (m) found.set(m[1].toUpperCase(), m[2]);
  }
  return found;
}

const local = localSigningIdentities();
const localDistribution = [...local].filter(([, name]) => /^Apple Distribution/.test(name));
if (localDistribution.length === 0) {
  die(
    `this machine holds no "Apple Distribution" code-signing identity.\n` +
      `  It has: ${local.size ? [...local.values()].join('; ') : '(none)'}\n\n` +
      `  A distribution certificate's PRIVATE key cannot travel with a CI job — sending\n` +
      `  one from Platform would make Platform a key escrow — so it has to be moved by\n` +
      `  hand: export it WITH its private key as a .p12 from Keychain Access on a machine\n` +
      `  that has it, and import it into this machine's login keychain.\n` +
      `  Failing here costs seconds. Failing later, after the archive, spends a build\n` +
      `  number at Apple that can never be reused.`
  );
}

// ── Apple's side ─────────────────────────────────────────────────────────────
const token = ascToken({
  keyId: process.env.HB_ASC_KEY_ID,
  issuerId: process.env.HB_ASC_ISSUER,
  p8: process.env.HB_ASC_KEY_P8,
});

// ── which bundles this archive will contain ──────────────────────────────────
// The app's own id first, then every OTHER PRODUCT_BUNDLE_IDENTIFIER the Xcode
// project declares. Each must be a CHILD of the app's id — iOS refuses to install
// an extension whose identifier is not, and provisioning one that is not would be
// registering somebody else's App ID.
//
// Read as text rather than through a plist parser: a .pbxproj is an OpenStep
// plist, `plutil` can read it, and doing so would make this script depend on the
// file staying valid for a tool that is not the one which consumes it. The
// setting is one line per build configuration and the same value repeats across
// Debug and Release, which the Set below collapses.
function bundleIdsInProject() {
  let src = '';
  try {
    src = fs.readFileSync(PBXPROJ, 'utf8');
  } catch {
    die(`cannot read ${PBXPROJ}, which is where the bundles in this archive are declared.`);
  }
  const found = new Set([BUNDLE_ID]);
  for (const m of src.matchAll(/^[ \t]*PRODUCT_BUNDLE_IDENTIFIER[ \t]*=[ \t]*"?([^";\n]+)"?[ \t]*;/gm)) {
    found.add(m[1].trim());
  }
  const extras = [...found].filter((id) => id !== BUNDLE_ID);
  for (const id of extras) {
    if (!id.startsWith(`${BUNDLE_ID}.`)) {
      die(
        `${PBXPROJ} declares a target that ships as ${id}, which is not inside the\n` +
          `  app's own identifier (${BUNDLE_ID}). An app extension's bundle id must be a\n` +
          `  child of its container's or iOS refuses to install it, and provisioning one\n` +
          `  here would be registering somebody else's App ID.`
      );
    }
  }
  return [BUNDLE_ID, ...extras.sort()];
}

// The two names Apple stores: the App ID's display name and the profile's. Both
// are derived, so a new target needs no edit here.
const suffixOf = (id) => (id === BUNDLE_ID ? '' : id.slice(BUNDLE_ID.length + 1));
const displayNameFor = (id) => (id === BUNDLE_ID ? APP_NAME : `${APP_NAME} ${suffixOf(id)}`);
const profileNameFor = (id) => (id === BUNDLE_ID ? PROFILE_NAME : `${PROFILE_NAME} ${suffixOf(id)}`);

async function ensureBundleId(identifier) {
  const existing = await ascAll(
    token,
    `/v1/bundleIds?filter[identifier]=${encodeURIComponent(identifier)}&limit=200`
  );
  // filter[identifier] is a PREFIX match, and the widget's id has the app's id as
  // its prefix. Match the whole thing.
  const hit = existing.find((b) => b.attributes?.identifier === identifier);
  if (hit) return hit;
  console.error(`registering bundle id ${identifier}…`);
  try {
    const created = await asc(token, '/v1/bundleIds', {
      method: 'POST',
      body: {
        data: {
          type: 'bundleIds',
          attributes: {
            identifier,
            name: displayNameFor(identifier),
            platform: 'IOS',
            seedId: TEAM_ID,
          },
        },
      },
    });
    return created.data;
  } catch (err) {
    if (err.status === 403) {
      die(
        `the API key may READ App IDs but not register them — that needs App Manager\n` +
          `  access and this key has Developer. Either issue an App Manager key (Apple does\n` +
          `  not allow an existing key's access to be raised) or register ${identifier}\n` +
          `  by hand at https://developer.apple.com/account/resources/identifiers/list`
      );
    }
    throw err;
  }
}

function sha1OfCertificate(base64Der) {
  return crypto
    .createHash('sha1')
    .update(Buffer.from(base64Der, 'base64'))
    .digest('hex')
    .toUpperCase();
}

// Returns { signing, all }: the certificate THIS machine can actually sign with,
// and every distribution certificate the team holds.
//
// A profile is minted against ALL of them rather than only the local one, and that
// is deliberate. A profile names the certificates it covers, and an archive can
// only be signed by a key the embedded profile lists — so a profile minted on one
// Mac, from the certificate that Mac happens to hold, is a profile no OTHER Mac in
// the team can use. It is reused silently by the branch below, so the failure lands
// at export time on the second machine, months later, reading as a signing
// misconfiguration rather than as "this profile was made somewhere else".
async function pickCertificates() {
  const certs = await ascAll(token, '/v1/certificates?limit=200');
  const all = [];
  const usable = [];
  // DISTRIBUTION is the modern unified "Apple Distribution"; IOS_DISTRIBUTION is
  // the legacy type, accepted because a team that still holds one can still sign
  // with it.
  for (const c of certs) {
    const type = c.attributes?.certificateType;
    if (type !== 'DISTRIBUTION' && type !== 'IOS_DISTRIBUTION') continue;
    const content = c.attributes?.certificateContent;
    if (!content) continue;
    const sha1 = sha1OfCertificate(content);
    const entry = { id: c.id, sha1, name: local.get(sha1), expires: c.attributes?.expirationDate };
    all.push(entry);
    if (local.has(sha1)) usable.push(entry);
  }
  if (usable.length === 0) {
    die(
      `none of the team's distribution certificates has its private key in this\n` +
        `  machine's keychain, so nothing here can sign an App Store archive.\n` +
        `  Local identities: ${[...local.values()].join('; ') || '(none)'}\n` +
        `  The team holds ${all.length} distribution certificate(s) at Apple.\n` +
        `  Export the matching certificate WITH its private key as a .p12 and import it.`
    );
  }
  // The one that stays valid longest, so a run does not pick a cert about to expire.
  usable.sort((a, b) => String(b.expires).localeCompare(String(a.expires)));
  return { signing: usable[0], all };
}

// What the app's signature carries that only its PROFILE can grant. A profile minted
// before the capability was switched on for the App ID lacks the entitlement, and
// Apple does not add one to a profile that already exists: signing with it fails
// the archive. So a profile counts only when it grants these. Keep the list in step
// with Sources/HealthBeat/Resources/HealthBeat.entitlements.
const REQUIRED_ENTITLEMENTS = {
  [BUNDLE_ID]: [
    'com.apple.developer.healthkit',
    'com.apple.developer.healthkit.access',
    'com.apple.developer.healthkit.background-delivery',
    'com.apple.developer.icloud-container-identifiers',
    'com.apple.developer.ubiquity-kvstore-identifier',
  ],
};

// The entitlements a profile grants, read out of its CMS envelope.
function profileEntitlements(profile) {
  const content = profile.attributes?.profileContent;
  if (!content) die(`the profile "${profile.attributes?.name}" came back from Apple with no content`);
  const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'hb-entitlements-'));
  try {
    const raw = path.join(tmp, 'profile.mobileprovision');
    fs.writeFileSync(raw, Buffer.from(content, 'base64'));
    const plistFile = path.join(tmp, 'profile.plist');
    fs.writeFileSync(plistFile, execFileSync('security', ['cms', '-D', '-i', raw], { maxBuffer: 32 * 1024 * 1024 }));
    return JSON.parse(
      execFileSync('plutil', ['-extract', 'Entitlements', 'json', '-o', '-', plistFile], { encoding: 'utf8' })
    );
  } finally {
    fs.rmSync(tmp, { recursive: true, force: true });
  }
}

// Does this profile cover the certificate this machine will sign with? An archive
// signed by a key the embedded profile does not list is refused at export, and the
// message is about export options rather than about the profile.
async function profileCoversCertificate(profile, certId) {
  const certs = await ascAll(token, `/v1/profiles/${profile.id}/certificates?limit=200`);
  return certs.some((c) => c.id === certId);
}

async function ensureProfile(bundleId, certs) {
  const identifier = bundleId.attributes?.identifier ?? BUNDLE_ID;
  const entitlements = REQUIRED_ENTITLEMENTS[identifier] ?? [];
  const profiles = await ascAll(
    token,
    '/v1/profiles?filter[profileType]=IOS_APP_STORE&include=bundleId&limit=200'
  );
  const forBundle = profiles.filter((p) => p.relationships?.bundleId?.data?.id === bundleId.id);
  const mine = forBundle.filter((p) => p.attributes?.profileState === 'ACTIVE');
  // Apple turns every profile of an App ID INVALID when its capabilities change,
  // and an invalid profile still holds its name: minting its successor under that
  // name is refused with 409 "Multiple profiles found with the name". It can never
  // sign anything again, so it goes.
  const stale = forBundle.filter((p) => p.attributes?.profileState !== 'ACTIVE');
  if (mine.length) {
    // Longest-lived first: a profile expiring next week is a failed release later.
    mine.sort((a, b) =>
      String(b.attributes?.expirationDate).localeCompare(String(a.attributes?.expirationDate))
    );
    for (const candidate of mine) {
      const granted = entitlements.length ? profileEntitlements(candidate) : {};
      if (entitlements.some((e) => !(e in granted))) continue;
      if (await profileCoversCertificate(candidate, certs.signing.id)) return candidate;
    }
    // Every active profile for this App ID was minted somewhere else, against a
    // certificate this machine has no private key for. Replacing them is safe and
    // is not the same as revoking a CERTIFICATE: a profile is a derived, freely
    // re-mintable object, and Xcode replaces them constantly. Nothing that has
    // already shipped depends on it.
    console.error(
      `  ${identifier}: ${mine.length} active profile(s), none covering this machine's ` +
        `certificate ${certs.signing.sha1} with ${entitlements.join(', ') || 'its entitlements'} — replacing`
    );
    stale.push(...mine);
  }
  for (const profile of stale) {
    try {
      await asc(token, `/v1/profiles/${profile.id}`, { method: 'DELETE' });
    } catch (err) {
      die(
        `could not delete the ${profile.attributes?.profileState} profile "${profile.attributes?.name}" for\n` +
          `  ${identifier} (${err.status ?? ''}). It is invalid, or does not cover the certificate\n` +
          `  this machine holds or the app's entitlements, so leaving it in place would fail the\n` +
          `  export instead — and Apple refuses a second profile under the same name.`
      );
    }
  }
  const name = profileNameFor(identifier);
  console.error(
    `no active App Store profile for ${bundleId.attributes?.identifier} — creating "${name}"…`
  );
  try {
    // No ?include here: App Store Connect answers 400 PARAMETER_ERROR.ILLEGAL
    // "The parameter 'include' can not be used with this request" on a POST. It is
    // a read-side parameter only, and the created profile comes back with
    // everything this needs anyway.
    const created = await asc(token, '/v1/profiles', {
      method: 'POST',
      body: {
        data: {
          type: 'profiles',
          attributes: { name, profileType: 'IOS_APP_STORE' },
          relationships: {
            bundleId: { data: { type: 'bundleIds', id: bundleId.id } },
            // ALL of them, not just this machine's — see pickCertificates().
            certificates: {
              data: certs.all.map((c) => ({ type: 'certificates', id: c.id })),
            },
          },
        },
      },
    });
    const missing = entitlements.filter((e) => !(e in profileEntitlements(created.data)));
    if (missing.length) {
      die(
        `Apple minted a fresh App Store profile for ${identifier} that still does not\n` +
          `  grant ${missing.join(', ')}. The App ID lacks the matching capability: enable it\n` +
          `  for ${identifier} at https://developer.apple.com/account/resources/identifiers/list\n` +
          `  (HealthKit with Clinical Health Records, iCloud with the container\n` +
          `  iCloud.ee.klemens.healthbeat) and run again.`
      );
    }
    return created.data;
  } catch (err) {
    if (err.status === 403) {
      die(
        `the API key may READ profiles but not create them — creating one needs App\n` +
          `  Manager access and this key has Developer. Either issue an App Manager key\n` +
          `  (Apple does not allow an existing key's access to be raised) or create the\n` +
          `  profile by hand for ${bundleId.attributes?.identifier} at\n` +
          `  https://developer.apple.com/account/resources/profiles/list`
      );
    }
    throw err;
  }
}

// ── install it where Xcode looks ─────────────────────────────────────────────
function installProfile(profile) {
  const content = profile.attributes?.profileContent;
  if (!content) die('the profile came back from Apple with no content');
  const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'hb-profile-'));
  const raw = path.join(tmp, 'profile.mobileprovision');
  fs.writeFileSync(raw, Buffer.from(content, 'base64'));
  // A .mobileprovision is a CMS envelope; the plist inside carries the UUID that
  // PROVISIONING_PROFILE_SPECIFIER wants.
  const plist = execFileSync('security', ['cms', '-D', '-i', raw], { maxBuffer: 32 * 1024 * 1024 });
  const plistFile = path.join(tmp, 'profile.plist');
  fs.writeFileSync(plistFile, plist);
  const uuid = execFileSync('plutil', ['-extract', 'UUID', 'raw', '-o', '-', plistFile], {
    encoding: 'utf8',
  }).trim();
  const dir = path.join(os.homedir(), 'Library', 'MobileDevice', 'Provisioning Profiles');
  fs.mkdirSync(dir, { recursive: true });
  fs.copyFileSync(raw, path.join(dir, `${uuid}.mobileprovision`));
  fs.rmSync(tmp, { recursive: true, force: true });
  return uuid;
}

const certs = await pickCertificates();
const cert = certs.signing;

// One profile per bundle in the archive, each installed where Xcode looks. The
// CERTIFICATE is the same for all of them — an extension is signed by the app's
// own distribution identity, only its PROFILE differs.
const wanted = bundleIdsInProject();
const profiles = {};
const names = {};
let appProfile = null;
for (const identifier of wanted) {
  const bundleId = await ensureBundleId(identifier);
  const profile = await ensureProfile(bundleId, certs);
  profiles[identifier] = installProfile(profile);
  names[identifier] = profile.attributes?.name ?? profileNameFor(identifier);
  console.error(
    `  ${identifier} -> "${names[identifier]}" ${profiles[identifier]}, expires ${profile.attributes?.expirationDate}`
  );
  if (identifier === BUNDLE_ID) appProfile = profile;
}

// Single-quoted, because build-ios.sh SOURCES this file and a profile name has
// spaces in it. Unquoted, `HB_PROFILE_NAME=Health Beat App Store` is a prefix
// assignment on a command called `Beat`, and the variable is left unset for
// `set -u` to trip over hundreds of lines later.
const sq = (v) => `'${String(v).replace(/'/g, `'\\''`)}'`;
const extras = wanted.filter((id) => id !== BUNDLE_ID);
const lines = [
  `HB_PROFILE_UUID=${sq(profiles[BUNDLE_ID])}`,
  `HB_PROFILE_NAME=${sq(names[BUNDLE_ID])}`,
  `HB_SIGNING_IDENTITY=${sq(cert.sha1)}`,
  // The map patch-project-signing.mjs pins per target, and the list the artefact
  // check proves actually reached the .ipa. JSON carries no single quotes, so it
  // rides inside them unharmed.
  `HB_PROFILE_MAP=${sq(JSON.stringify(profiles))}`,
  `HB_EXTENSION_IDS=${sq(extras.join(' '))}`,
];
console.error(
  `signing as "${cert.name}" (${cert.sha1})\n` +
    `app profile "${names[BUNDLE_ID]}" ${profiles[BUNDLE_ID]}, expires ${appProfile?.attributes?.expirationDate}`
);
if (OUT) fs.writeFileSync(OUT, lines.join('\n') + '\n');
else console.log(lines.join('\n'));
