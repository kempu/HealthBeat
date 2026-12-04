// write-asc-key.mjs — put the App Store Connect .p8 on disk for altool, and only
// for altool.
//
//   node scripts/ci/write-asc-key.mjs <dir>
//
// Everything else in this release keeps the private key in memory: asc-api.mjs
// signs its own JWTs, so the key reaches Apple without ever being a file. altool
// is the exception — it can only read an API key from a FILE, named
// AuthKey_<KEY_ID>.p8 in a directory named by API_PRIVATE_KEYS_DIR — so
// build-ios.sh writes it into a private temp dir for the length of the validate
// and upload calls, and its EXIT trap removes the whole tree afterwards.
//
// This exists as a script rather than a shell one-liner so the THREE SHAPES a .p8
// arrives in are handled by normalisePem, the same function asc-api.mjs uses, in
// one place: a pipeline variable, an env file and a vault field each mangle a PEM
// differently — literal backslash-n instead of newlines, or the whole thing
// base64-encoded a second time. A `sed 's/\\n/\n/g'` handles one of those and
// leaves the others as an opaque "unsupported" error out of altool.
import fs from 'node:fs';
import path from 'node:path';
import { normalisePem } from './asc-api.mjs';

const dir = process.argv[2];
const keyId = process.env.HB_ASC_KEY_ID;
const p8 = process.env.HB_ASC_KEY_P8;

if (!dir) {
  console.error('usage: write-asc-key.mjs <dir>');
  process.exit(1);
}
if (!keyId) {
  console.error('write-asc-key: HB_ASC_KEY_ID is not set');
  process.exit(1);
}
if (!p8) {
  console.error('write-asc-key: HB_ASC_KEY_P8 is not set');
  process.exit(1);
}

let pem;
try {
  pem = normalisePem(p8);
} catch (err) {
  console.error(
    `write-asc-key: HB_ASC_KEY_P8 is not a usable private key (${err.message}).\n` +
      '  It should be the contents of the .p8 Apple issued, in any of the shapes a\n' +
      '  vault or env file mangles it into. A variable that exists but holds no value\n' +
      '  arrives as the literal token $HB_ASC_KEY_P8.'
  );
  process.exit(1);
}

fs.mkdirSync(dir, { recursive: true, mode: 0o700 });
const out = path.join(dir, `AuthKey_${keyId}.p8`);
fs.writeFileSync(out, pem, { mode: 0o600 });
console.error(`wrote ${path.basename(out)} for altool`);
