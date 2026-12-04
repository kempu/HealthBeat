// appstore-submit.mjs — everything that happens AFTER the binary reaches Apple.
//
// build-ios.sh uploads with altool and stops there. An uploaded build is not yet
// a build anyone can install: Apple processes it for several minutes, and until it
// reports VALID it cannot be given a "What to Test" note or handed to a TestFlight
// group. That waiting, and the calls after it, are what this script is for — they
// are the manual steps this pipeline exists to remove.
//
//   wait for processing -> write What to Test -> add to the internal TestFlight
//   group -> reconcile the tester list  [-> attach to the version and submit]
//
// UPLOADING IS NOT RELEASING, AND THAT IS WHY THE GROUP STEP EXISTS. A tester only
// ever reaches a build through a GROUP. A sibling app's history is the worked
// example: three builds were uploaded, all processed cleanly, and its group held
// zero builds and zero testers — so not one of them was installable by anybody,
// and nothing said so.
//
// The last step only runs when HB_APPSTORE_SUBMIT=true. It is off by default:
// internal TestFlight testers need no Beta App Review and no store review, so the
// default run puts a build in testers' hands and asks Apple for nothing beyond
// ingestion. Turning it on starts a review that a human normally wants to time.
import { appByBundleId, asc, ascAll, ascToken, sleep } from './asc-api.mjs';

const BUNDLE_ID = process.env.HB_BUNDLE_ID || 'ee.klemens.healthbeat';
const BUILD_NUMBER = process.env.HB_BUILD_NUMBER;
const VERSION = process.env.HB_VERSION;
const GROUP_NAME = process.env.HB_TESTFLIGHT_GROUP || 'Health Beat Testing';
const SUBMIT = String(process.env.HB_APPSTORE_SUBMIT || 'false') === 'true';
const NOTES_RAW = process.env.HB_RELEASE_NOTES || '';
const LOCALE = 'en-US';
const ASC_PLATFORM = process.env.HB_ASC_PLATFORM === 'MAC_OS' ? 'MAC_OS' : 'IOS';
// Processing usually takes 5–15 minutes and occasionally much longer. The step
// that runs this is allowed two hours; stop well inside that so the failure is
// ours and legible rather than a killed step.
const WAIT_MINUTES = Number(process.env.HB_PROCESSING_WAIT_MINUTES || 60);

if (!BUILD_NUMBER) {
  console.error('appstore-submit: HB_BUILD_NUMBER is not set');
  process.exit(1);
}

const token = ascToken({
  keyId: process.env.HB_ASC_KEY_ID,
  issuerId: process.env.HB_ASC_ISSUER,
  p8: process.env.HB_ASC_KEY_P8,
});

// "\n" arrives as two literal characters when the note came from an env file or a
// pipeline variable; nobody wants to read that on a TestFlight card.
//
// AND AN UNSUBSTITUTED VARIABLE IS NOT A RELEASE NOTE. Platform passes the raw
// $NAME token through for a variable that exists but holds no value, so a step
// that maps HB_RELEASE_NOTES against an empty variable would publish the literal
// string "$HB_RELEASE_NOTES" to testers as What to Test. Treat that shape as
// "nothing was supplied", which is the truth.
const NOTES = /^\$[A-Z0-9_]+$/.test(NOTES_RAW.trim()) ? '' : NOTES_RAW;
const whatsNew = NOTES.replace(/\\n/g, '\n').trim();
// Apple holds at most 4000 characters of What to Test. A longer note is refused
// here rather than cut, before anything is waited for.
if (whatsNew.length > 4000) {
  console.error(
    `appstore-submit: HB_RELEASE_NOTES is ${whatsNew.length} characters; App Store Connect ` +
      'takes at most 4000 for What to Test. Shorten it.'
  );
  process.exit(1);
}

const app = await appByBundleId(token, BUNDLE_ID);
if (!app) {
  console.error(
    `appstore-submit: App Store Connect has no ${ASC_PLATFORM} app for ${BUNDLE_ID}.\n` +
      `  The binary may have uploaded and still have nowhere to land. Create the app\n` +
      `  record first at https://appstoreconnect.apple.com/apps — the API cannot, app\n` +
      `  creation is one of the few things it does not expose.`
  );
  process.exit(1);
}
console.log(`app: ${app.attributes?.name} (${app.id})`);

// ── 1. wait for Apple to finish processing ───────────────────────────────────
async function findBuild() {
  const builds = await ascAll(
    token,
    `/v1/builds?filter[app]=${app.id}&filter[version]=${encodeURIComponent(BUILD_NUMBER)}` +
      (VERSION ? `&filter[preReleaseVersion.version]=${encodeURIComponent(VERSION)}` : '') +
      '&limit=10'
  );
  return builds[0] ?? null;
}

const deadline = Date.now() + WAIT_MINUTES * 60_000;
let build = null;
let lastState = '';
while (Date.now() < deadline) {
  build = await findBuild();
  const state = build?.attributes?.processingState ?? 'NOT VISIBLE YET';
  if (state !== lastState) {
    console.log(`build ${BUILD_NUMBER}: ${state}`);
    lastState = state;
  }
  if (state === 'VALID') break;
  if (state === 'INVALID' || state === 'FAILED') {
    console.error(
      `\nappstore-submit: Apple rejected build ${BUILD_NUMBER} during processing (${state}).\n` +
        `  APPLE'S REASON ARRIVES BY MAIL ONLY. App Store Connect shows "Invalid Binary"\n` +
        `  with no text and the API gives no reason either, so search the account\n` +
        `  holder's mail for the ITMS- code before spending an hour in the ASC UI.`
    );
    process.exit(1);
  }
  await sleep(30_000);
}
if (!build || build.attributes?.processingState !== 'VALID') {
  console.error(
    `appstore-submit: build ${BUNDLE_ID} ${BUILD_NUMBER} did not reach VALID within ` +
      `${WAIT_MINUTES} minutes. The upload succeeded — re-run this script rather than ` +
      `rebuilding, since a rebuild would spend another build number.`
  );
  process.exit(1);
}
console.log(`build ${BUILD_NUMBER} is VALID (${build.id})`);

// A build Apple holds as VALID can still be undistributable, and this is the way
// it usually happens: no export-compliance answer means "Missing Compliance" in
// the UI and nothing installable for a tester, while every step here reports
// success. build-ios.sh asserts ITSAppUsesNonExemptEncryption is in the artefact
// before uploading, so reaching this line without it should be impossible — which
// is exactly why it is worth saying when it happens anyway.
if (build.attributes?.usesNonExemptEncryption === null) {
  console.error(
    `\nappstore-submit: Apple holds NO export-compliance answer for this build, so it\n` +
      `  will sit as "Missing Compliance" and no tester can install it. The key\n` +
      `  ITSAppUsesNonExemptEncryption is missing from the uploaded Info.plist.`
  );
  process.exit(1);
}

// ── 2. What to Test ──────────────────────────────────────────────────────────
if (whatsNew) {
  const locs = await ascAll(token, `/v1/builds/${build.id}/betaBuildLocalizations`);
  const existing = locs.find((l) => l.attributes?.locale === LOCALE);
  if (existing) {
    await asc(token, `/v1/betaBuildLocalizations/${existing.id}`, {
      method: 'PATCH',
      body: {
        data: { type: 'betaBuildLocalizations', id: existing.id, attributes: { whatsNew } },
      },
    });
  } else {
    await asc(token, '/v1/betaBuildLocalizations', {
      method: 'POST',
      body: {
        data: {
          type: 'betaBuildLocalizations',
          attributes: { locale: LOCALE, whatsNew },
          relationships: { build: { data: { type: 'builds', id: build.id } } },
        },
      },
    });
  }
  console.log(`wrote What to Test (${whatsNew.length} chars)`);
} else {
  console.log('no release notes supplied — the build keeps whatever What to Test it has');
}

// ── 3. hand it to the internal TestFlight group ──────────────────────────────
// Internal groups need no Beta App Review, so a build added here is installable as
// soon as this call returns. An external group would wait on Apple.
const groups = await ascAll(token, `/v1/apps/${app.id}/betaGroups?limit=200`);
let group =
  groups.find((g) => g.attributes?.name === GROUP_NAME) ??
  groups.find((g) => g.attributes?.isInternalGroup);
if (!group) {
  console.log(`no TestFlight group yet — creating internal group "${GROUP_NAME}"…`);
  const created = await asc(token, '/v1/betaGroups', {
    method: 'POST',
    body: {
      data: {
        type: 'betaGroups',
        attributes: { name: GROUP_NAME, isInternalGroup: true },
        relationships: { app: { data: { type: 'apps', id: app.id } } },
      },
    },
  });
  group = created.data;
}
// Apple reports a build VALID before its TestFlight groups know the build. One
// sibling app's build turned VALID a minute after the upload, took its What to
// Test, and the assignment below was then answered
//
//   404 NOT_FOUND
//   "There is no resource of type 'builds' with id '<the id just used twice>'"
//
// which failed the release with the build uploaded and in front of nobody. The
// build exists, so that 404 is asked again, for about fifteen minutes (the next
// run's build was taken after four); after that Apple's answer fails the run as
// before. Any other 404 (the group) is ours.
const GROUP_ASSIGN_WAITS_SECONDS = [5, 10, 20, 30, ...Array(14).fill(60)];
async function assignBuildToGroup(group) {
  for (let attempt = 0; ; attempt++) {
    try {
      return await asc(token, `/v1/betaGroups/${group.id}/relationships/builds`, {
        method: 'POST',
        body: { data: [{ type: 'builds', id: build.id }] },
      });
    } catch (err) {
      const buildUnknown = err.status === 404 && /resource of type 'builds'/.test(String(err.payload));
      if (!buildUnknown || attempt >= GROUP_ASSIGN_WAITS_SECONDS.length) throw err;
      const wait = GROUP_ASSIGN_WAITS_SECONDS[attempt];
      console.log(
        `TestFlight's groups do not know build ${BUILD_NUMBER} yet (404) — asking again in ` +
          `${wait} s (${attempt + 1}/${GROUP_ASSIGN_WAITS_SECONDS.length})`
      );
      await sleep(wait * 1000);
    }
  }
}

// A group created with "Enable automatic distribution" receives every build the
// moment Apple finishes processing it, and Apple REFUSES a manual assignment to
// such a group rather than treating it as a no-op:
//
//   422 ENTITY_UNPROCESSABLE
//   "Builds cannot be assigned to this internal group."
//
// So a release that was in front of the testers would be reported as failed. The
// flag is readable, so ask rather than guess. `hasAccessToAllBuilds` is what the
// checkbox sets, and it cannot be changed after the group is created.
if (group.attributes?.hasAccessToAllBuilds) {
  console.log(
    `TestFlight group "${group.attributes?.name}" distributes automatically, so build ` +
      `${BUILD_NUMBER} reached it as soon as processing finished — nothing to assign.`
  );
} else {
  try {
    await assignBuildToGroup(group);
    console.log(`build ${BUILD_NUMBER} is available to TestFlight group "${group.attributes?.name}"`);
  } catch (err) {
    // Re-running on a build the group already has is not a failure.
    if (err.status === 409) {
      console.log(`group "${group.attributes?.name}" already had this build`);
    } else if (err.status === 422 && /cannot be assigned/i.test(String(err.payload))) {
      // The attribute said otherwise but Apple disagrees; Apple is the authority.
      console.log(
        `group "${group.attributes?.name}" refuses manual assignment, which means it ` +
          `distributes automatically — the build is already there.`
      );
    } else {
      throw err;
    }
  }
}

// ── 3b. make sure the people who are supposed to get it are in the group ────
// An INTERNAL tester has to already be a user on the App Store Connect team; this
// cannot invite a stranger, and Apple answers 409/422 rather than doing something
// surprising if you try. Adding one who is already there is a no-op, so this runs
// on every release and the group does not quietly drift back to empty.
const wanted = (process.env.HB_TESTFLIGHT_TESTERS || '')
  .split(/[,\s]+/)
  .map((e) => e.trim().toLowerCase())
  .filter((e) => e.includes('@'));
if (wanted.length) {
  const existing = await ascAll(token, `/v1/betaGroups/${group.id}/betaTesters?limit=200`);
  const have = new Set(existing.map((t) => String(t.attributes?.email || '').toLowerCase()));
  for (const email of wanted) {
    if (have.has(email)) {
      console.log(`tester ${email} is already in "${group.attributes?.name}"`);
      continue;
    }
    try {
      await asc(token, '/v1/betaTesters', {
        method: 'POST',
        body: {
          data: {
            type: 'betaTesters',
            attributes: { email },
            relationships: { betaGroups: { data: [{ type: 'betaGroups', id: group.id }] } },
          },
        },
      });
      console.log(`invited ${email} to TestFlight group "${group.attributes?.name}"`);
    } catch (err) {
      // Not fatal. The build is already on TestFlight and installable by whoever is
      // in the group; a tester who cannot be added is worth saying out loud rather
      // than worth failing a release over.
      console.error(
        `could not add ${email}: ${err.status ?? ''} ${String(err.message).split('\n')[0]}\n` +
          `  An internal tester must already be a user on the App Store Connect team, ` +
          `with access to this app. Add them under Users and Access first, or use an ` +
          `external group.`
      );
    }
  }
} else {
  console.error(
    `NOTE: HB_TESTFLIGHT_TESTERS is empty, so nobody is reconciled into ` +
      `"${group.attributes?.name}". A group with no testers means this build reaches ` +
      `nobody.`
  );
}

if (!group.attributes?.isInternalGroup) {
  console.log(
    `NOTE: "${group.attributes?.name}" is an EXTERNAL group, so this build waits on\n` +
      `      Apple's Beta App Review before testers can install it.`
  );
}

if (!SUBMIT) {
  console.log('\nHB_APPSTORE_SUBMIT is not true — stopping at TestFlight, as intended.');
  process.exit(0);
}

// ── 4. optional: attach to the store version and submit for review ───────────
// Apple allows exactly ONE editable version row at a time, so a build can only
// attach to the version whose number matches it — a 1.1 build cannot attach to a
// 1.0 row, and a second row cannot be created beside it. That rename is a human's
// job in the UI; this reports it rather than guessing.
const versions = await ascAll(
  token,
  `/v1/apps/${app.id}/appStoreVersions?filter[platform]=${ASC_PLATFORM}&limit=50`
);
const editableStates = new Set([
  'PREPARE_FOR_SUBMISSION',
  'DEVELOPER_REJECTED',
  'REJECTED',
  'METADATA_REJECTED',
  'INVALID_BINARY',
]);
const version = versions.find((v) => editableStates.has(v.attributes?.appStoreState));
if (!version) {
  console.error(
    `appstore-submit: no editable App Store version row to attach to. States seen: ` +
      versions.map((v) => `${v.attributes?.versionString} ${v.attributes?.appStoreState}`).join(', ')
  );
  process.exit(1);
}
if (VERSION && version.attributes?.versionString !== VERSION) {
  console.error(
    `appstore-submit: the editable version row is ${version.attributes?.versionString} but this\n` +
      `  build is ${VERSION}. Apple allows only ONE editable version, so rename the row in\n` +
      `  App Store Connect rather than creating a second one beside it.`
  );
  process.exit(1);
}
await asc(token, `/v1/appStoreVersions/${version.id}/relationships/build`, {
  method: 'PATCH',
  body: { data: { type: 'builds', id: build.id } },
});
console.log(`attached build ${BUILD_NUMBER} to version ${version.attributes?.versionString}`);

// A rejected submission must be CANCELLED before a new one is accepted; Apple
// answers "Version is not ready to be submitted yet" otherwise. Cancelling is
// asynchronous — it sits in CANCELING, then reads COMPLETE. COMPLETE is also what
// a cancelled submission reports, so it never means "approved".
const open = await ascAll(
  token,
  `/v1/reviewSubmissions?filter[app]=${app.id}&filter[state]=READY_FOR_REVIEW,WAITING_FOR_REVIEW,IN_REVIEW,UNRESOLVED_ISSUES&limit=50`
);
for (const sub of open) {
  if (sub.attributes?.state !== 'UNRESOLVED_ISSUES') {
    console.log(`a submission is already ${sub.attributes?.state} — leaving it alone`);
    process.exit(0);
  }
  console.log('cancelling the rejected submission before creating a new one…');
  await asc(token, `/v1/reviewSubmissions/${sub.id}`, {
    method: 'PATCH',
    body: { data: { type: 'reviewSubmissions', id: sub.id, attributes: { canceled: true } } },
  });
  for (let i = 0; i < 20; i++) {
    await sleep(15_000);
    const now = await asc(token, `/v1/reviewSubmissions/${sub.id}`);
    if (now.data.attributes.state === 'COMPLETE') break;
  }
}

const submission = await asc(token, '/v1/reviewSubmissions', {
  method: 'POST',
  body: {
    data: {
      type: 'reviewSubmissions',
      attributes: { platform: ASC_PLATFORM },
      relationships: { app: { data: { type: 'apps', id: app.id } } },
    },
  },
});
await asc(token, '/v1/reviewSubmissionItems', {
  method: 'POST',
  body: {
    data: {
      type: 'reviewSubmissionItems',
      relationships: {
        reviewSubmission: { data: { type: 'reviewSubmissions', id: submission.data.id } },
        appStoreVersion: { data: { type: 'appStoreVersions', id: version.id } },
      },
    },
  },
});
await asc(token, `/v1/reviewSubmissions/${submission.data.id}`, {
  method: 'PATCH',
  body: {
    data: {
      type: 'reviewSubmissions',
      id: submission.data.id,
      attributes: { submitted: true },
    },
  },
});
console.log(`submitted version ${version.attributes?.versionString} for App Store review`);
