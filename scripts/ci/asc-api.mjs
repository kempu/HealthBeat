// asc-api.mjs — App Store Connect REST API: a token signer and a fetch wrapper.
//
// Shared by everything here that talks to Apple. It calls the REST API directly
// rather than going through altool/fastlane so the private key stays IN MEMORY:
// it arrives as an environment variable on the job and is never written to disk
// on this half of the release. (build-ios.sh does have to put it on disk briefly
// for `xcrun altool`, which can only read a key from a file — it writes it 0600
// into a private temp dir and removes it on exit.)
//
// A key is (key_id, issuer_id, .p8 contents). ACCESS LEVEL MATTERS AND IS NOT
// VISIBLE FROM THE KEY ITSELF: uploading a build needs only Developer, but
// registering a bundle id, creating a profile, editing TestFlight groups and
// submitting for review all answer 403 without App Manager. Apple does not allow
// an existing key's access to be raised, so a 403 here means a NEW key, not a
// settings change. Health Beat uses the team's App Manager key, shared into the
// HBDROID vault from vlt/pod/appstore/submit-key — an ASC key is team-wide, and
// Health Beat is on the same team (MDR86YLBVY) as every other app in this account.
import crypto from 'node:crypto';

const BASE = 'https://api.appstoreconnect.apple.com';

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

// A .p8 reaches us through a pipeline variable, an env file or a vault field, and
// each of those mangles it differently: literal backslash-n instead of newlines,
// or the whole PEM base64-encoded a second time. Accept all three shapes rather
// than failing with crypto's opaque "unsupported" error.
export function normalisePem(value) {
  let s = String(value ?? '').trim();
  if (!s) throw new Error('empty private key');
  s = s.replace(/\\n/g, '\n');
  if (!s.includes('BEGIN')) {
    s = Buffer.from(s, 'base64').toString('utf8').trim();
  }
  if (!s.includes('BEGIN')) {
    throw new Error('private key is neither PEM nor base64-encoded PEM');
  }
  return s + '\n';
}

export function ascToken({ keyId, issuerId, p8 }) {
  for (const [name, v] of [['key id', keyId], ['issuer id', issuerId], ['private key', p8]]) {
    if (!v) throw new Error(`App Store Connect ${name} is missing`);
  }
  const b64u = (o) => Buffer.from(JSON.stringify(o)).toString('base64url');
  const now = Math.floor(Date.now() / 1000);
  const head = b64u({ alg: 'ES256', kid: keyId, typ: 'JWT' });
  // Apple rejects a token whose lifetime exceeds 20 minutes.
  const body = b64u({ iss: issuerId, iat: now, exp: now + 15 * 60, aud: 'appstoreconnect-v1' });
  const key = crypto.createPrivateKey(normalisePem(p8));
  // ES256 wants the raw r||s pair, not the DER SEQUENCE node signs by default.
  const sig = crypto.sign('sha256', Buffer.from(`${head}.${body}`), {
    key,
    dsaEncoding: 'ieee-p1363',
  });
  return `${head}.${body}.${sig.toString('base64url')}`;
}

export async function asc(token, path, { method = 'GET', body, retries = 4 } = {}) {
  const url = path.startsWith('http') ? path : BASE + path;
  for (let attempt = 0; ; attempt++) {
    let res;
    try {
      res = await fetch(url, {
        method,
        headers: {
          Authorization: `Bearer ${token}`,
          'Content-Type': 'application/json',
        },
        body: body === undefined ? undefined : JSON.stringify(body),
      });
    } catch (err) {
      if (attempt >= retries) throw err;
      await sleep(2000 * (attempt + 1));
      continue;
    }
    // 429 and 5xx are worth another go; a 4xx is our mistake and repeating it
    // only makes the log longer.
    if ((res.status === 429 || res.status >= 500) && attempt < retries) {
      await sleep(3000 * (attempt + 1));
      continue;
    }
    const text = await res.text();
    if (!res.ok) {
      const err = new Error(`App Store Connect ${method} ${path} -> ${res.status}\n${text}`);
      err.status = res.status;
      err.payload = text;
      throw err;
    }
    return text ? JSON.parse(text) : null;
  }
}

// Walks Apple's cursor pagination so callers never silently see only page one.
export async function ascAll(token, path) {
  const out = [];
  let next = path;
  while (next) {
    const page = await asc(token, next);
    out.push(...(page.data ?? []));
    next = page.links?.next ?? null;
  }
  return out;
}

// `filter[bundleId]` MATCHES ON A PREFIX, not on the whole id, and Health Beat is
// exactly the shape that breaks on: ee.klemens.healthbeat is a prefix of
// ee.klemens.healthbeat.widgets, so a lookup for the app can come back with the
// widget's row first and the release then waits for a build that will never
// appear under it. Every lookup by bundle id in this directory goes through here.
export async function appByBundleId(token, bundleId) {
  const apps = await ascAll(token, `/v1/apps?filter[bundleId]=${encodeURIComponent(bundleId)}`);
  return apps.find((candidate) => candidate.attributes?.bundleId === bundleId) ?? null;
}

export { sleep, BASE };
