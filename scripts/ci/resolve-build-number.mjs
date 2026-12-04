// Verify Platform's allocated build against App Store Connect without changing it.
// Usage: node resolve-build-number.mjs <allocated version> <allocated build>
// A collision must be corrected in Platform Releases before starting a new run.
import { pathToFileURL } from 'node:url';
import { appByBundleId, ascAll, ascToken } from './asc-api.mjs';
import { validateReleaseValues } from './release-version.mjs';

// A CFBundleVersion is a dotted numeric sequence, not an integer — Apple accepts
// "42", "42.1" and "1.0.0" alike. Compare them the way Apple does rather than
// through parseInt, which reads "42.1" as 42 and would hand back a number Apple
// refuses.
export function compareBundleVersions(a, b) {
  const partsOf = (v) => String(v).split('.').map((p) => Number.parseInt(p, 10) || 0);
  const x = partsOf(a);
  const y = partsOf(b);
  for (let i = 0; i < Math.max(x.length, y.length); i++) {
    const d = (x[i] ?? 0) - (y[i] ?? 0);
    if (d !== 0) return d < 0 ? -1 : 1;
  }
  return 0;
}

// Kept pure so collision handling can be verified without calling Apple.
export function chooseBuildNumber(allocated, taken) {
  validateReleaseValues('1', String(allocated));
  const conflicts = taken.filter((value) => compareBundleVersions(String(allocated), value) <= 0);
  if (conflicts.length) {
    throw new Error('Platform allocated a build number that is not above the builds already at Apple. ' +
      'Advance the iOS scheme build counter in Platform Releases and start a new run.');
  }
  return allocated;
}

// THE VERSION MUST NOT GO BACKWARDS. Health Beat's version comes from the scheme it
// shares with the Android app, and the app record may already hold a higher
// train uploaded by hand from Xcode (the project said 1.1 before this pipeline
// existed). Apple refuses a version below one it has approved (ITMS-90062) and
// files a lower one as a separate, older-looking train otherwise, so a version
// below the highest Apple holds is refused here, before anything is built.
export function checkVersionNotBehind(allocated, existing) {
  const ahead = existing.filter((v) => compareBundleVersions(v, allocated) > 0).sort(compareBundleVersions);
  if (ahead.length) {
    throw new Error(`Platform allocated version ${allocated}, but App Store Connect already holds ` +
      `${ahead[ahead.length - 1]}. Raise the Health Beat scheme's next version above it in ` +
      'Platform Releases and start a new run.');
  }
  return allocated;
}

// ── the App Store Connect half ───────────────────────────────────────────────
// Read through preReleaseVersions rather than /v1/builds: the marketing version
// lives on the preReleaseVersion (a build carries only its CFBundleVersion, so
// filtering builds by version means reading `included`, which ascAll discards),
// and the collection is per PLATFORM.
export async function takenBuildNumbers(token, { bundleId, version, platform = 'IOS' }) {
  const app = await appByBundleId(token, bundleId);
  // Not an error. The very first release of an app can happen before anything has
  // been uploaded, and there is nothing at Apple to collide with.
  if (!app) return { app: null, taken: [], versions: [] };

  // Every train the app holds on this platform: TestFlight's and the App Store's.
  const trains = await ascAll(
    token,
    `/v1/preReleaseVersions?filter[app]=${app.id}&filter[platform]=${platform}&limit=200`
  );
  const storeVersions = await ascAll(
    token,
    `/v1/apps/${app.id}/appStoreVersions?filter[platform]=${platform}&limit=200`
  );
  const versions = [
    ...trains.map((v) => v.attributes?.version),
    ...storeVersions.map((v) => v.attributes?.versionString),
  ].filter(Boolean);

  const pre = trains.filter((v) => v.attributes?.version === version);
  if (!pre.length) return { app, taken: [], versions };

  const taken = [];
  for (const v of pre) {
    const builds = await ascAll(token, `/v1/preReleaseVersions/${v.id}/builds?limit=200`);
    // Every build counts, INVALID and EXPIRED ones included: Apple refuses the
    // number, not the binary, and a build that failed processing or aged out has
    // still spent it.
    for (const b of builds) if (b.attributes?.version) taken.push(b.attributes.version);
  }
  return { app, taken, versions };
}

// ── run ──────────────────────────────────────────────────────────────────────
if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  const [version, preferredRaw] = process.argv.slice(2);
  const bundleId = process.env.HB_BUNDLE_ID || 'ee.klemens.healthbeat';
  const platform = process.env.HB_ASC_PLATFORM || 'IOS';
  let preferred;

  try {
    validateReleaseValues(version, preferredRaw);
    preferred = Number(preferredRaw);
  } catch (error) {
    console.error(`resolve-build-number: ${error.message}`);
    process.exit(1);
  }

  let token;
  try {
    token = ascToken({
      keyId: process.env.HB_ASC_KEY_ID,
      issuerId: process.env.HB_ASC_ISSUER,
      p8: process.env.HB_ASC_KEY_P8,
    });
  } catch (err) {
    console.error(
      `resolve-build-number: cannot sign an App Store Connect token (${err.message}).\n` +
        '  The same key is needed to resolve the provisioning profiles, upload the\n' +
        '  binary and hand it to TestFlight, so this run cannot finish either way.'
    );
    process.exit(1);
  }

  let result;
  try {
    result = await takenBuildNumbers(token, { bundleId, version, platform });
  } catch (err) {
    console.error(
      `resolve-build-number: App Store Connect would not say what it holds for ` +
        `${bundleId} ${version} on ${platform}.\n  ${err.message}\n` +
        '  Refusing to guess: a number Apple has already accepted is spent for ever,\n' +
        '  and the run would learn that only after the archive.'
    );
    process.exit(1);
  }

  const { app, taken, versions } = result;
  let chosen;
  try {
    checkVersionNotBehind(version, versions);
    chosen = chooseBuildNumber(preferred, taken);
  }
  catch (error) {
    console.error(`resolve-build-number: ${error.message}`);
    process.exit(1);
  }

  if (!app) {
    console.error(`  App Store Connect has no app record for ${bundleId} yet — nothing to collide with`);
  } else if (!taken.length) {
    console.error(`  App Store Connect holds no ${version} build yet (${app.attributes?.name ?? app.id})`);
  } else {
    const sorted = [...taken].sort(compareBundleVersions);
    const shown = sorted.slice(-5).join(', ');
    console.error(
      `  App Store Connect holds ${taken.length} build(s) at ${version}: ` +
        `${taken.length > 5 ? '…, ' : ''}${shown}`
    );
  }
  console.error(`  Platform allocated ${preferred}; Apple accepts that allocation unchanged.`);

  process.stdout.write(String(chosen));
}
