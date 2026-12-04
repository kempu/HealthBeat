// write-export-options.mjs — the ExportOptions.plist, with one entry per bundle.
//
//   node scripts/ci/write-export-options.mjs <out.plist> <team> <profile-map-json>
//
// A single-target app can have this file written by a heredoc in the shell script.
// Health Beat cannot: `provisioningProfiles` needs a key for the app AND for the
// embedded widget extension, and `xcodebuild -exportArchive` fails naming only the
// first one it cannot resolve — so a heredoc that has drifted out of step with the
// project costs one export per missing entry to discover.
//
// The map comes from appstore-profile.mjs, which minted the profiles, so the file
// and the profiles cannot disagree.
import fs from 'node:fs';

const [out, team, mapJson] = process.argv.slice(2);
if (!out || !team || !mapJson) {
  console.error('usage: write-export-options.mjs <out.plist> <team> <profile-map-json>');
  process.exit(1);
}

let map;
try {
  map = JSON.parse(mapJson);
} catch (err) {
  console.error(`write-export-options: the profile map is not JSON (${err.message})`);
  process.exit(1);
}
if (!Object.keys(map).length) {
  console.error('write-export-options: the profile map is empty');
  process.exit(1);
}

// A bundle id and a UUID are both restricted character sets, but escaping them is
// still cheaper than a mangled plist that xcodebuild reports as an export-options
// error rather than as bad XML.
const esc = (s) =>
  String(s).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;');

const entries = Object.entries(map)
  .map(([bundle, uuid]) => `    <key>${esc(bundle)}</key><string>${esc(uuid)}</string>`)
  .join('\n');

fs.writeFileSync(
  out,
  `<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>method</key><string>app-store-connect</string>
  <key>destination</key><string>export</string>
  <key>teamID</key><string>${esc(team)}</string>
  <key>signingStyle</key><string>manual</string>
  <key>signingCertificate</key><string>Apple Distribution</string>
  <key>stripSwiftSymbols</key><true/>
  <key>uploadSymbols</key><true/>
  <key>provisioningProfiles</key>
  <dict>
${entries}
  </dict>
</dict>
</plist>
`
);

console.error(`wrote ${out} with ${Object.keys(map).length} provisioning profile(s)`);
