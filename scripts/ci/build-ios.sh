#!/usr/bin/env bash
#
# build-ios.sh — archive Health Beat for iOS, sign it for the App Store, upload it,
# and hand it to the internal TestFlight group.
#
#   guards -> version -> build number -> profiles -> patch -> archive
#   -> export -> verify the ARTEFACT -> validate -> upload -> appstore-submit.mjs
#
# The shape is the Flux Post, EA and podnod release scripts', and everything those
# pipelines learned the expensive way applies here unchanged — the seed-OS refusal,
# manual signing, the allocated build-number check, checking the artefact rather
# than the config meant to produce it. scripts/ci/README.md carries the reasoning.
# What is specific to Health Beat:
#
#   1. TWO BUNDLES ARE SIGNED, NOT ONE. The archive embeds the widget extension
#      (ee.klemens.healthbeat.widgets), which has its own App ID and therefore its
#      own App Store profile. A mis-signed extension is accepted by Apple,
#      processed, distributed — and then fails to INSTALL on a tester's phone.
#
#   2. THE APP LIVES ON HEALTHKIT. The HealthKit entitlements (with background
#      delivery and clinical health records) and iCloud are granted by the PROFILE,
#      so they are read back out of the SIGNED APP below: a build without them
#      installs and then reads nothing.
#
#   3. THERE ARE NO SWIFT PACKAGES. The project resolves nothing over the network,
#      which is why this script has none of EA's SwiftPM pre-fetch machinery.
#
# Credentials arrive as environment variables from the Platform pipeline and are
# never echoed: a step's COMMANDS go into the run log, its environment does not.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
cd "$ROOT"

say() { printf '\n\033[1m== %s\033[0m\n' "$*"; }
die() { printf '\nerror: %s\n' "$*" >&2; exit 1; }

# Read a TOP-LEVEL plist key whose NAME CONTAINS DOTS.
#
# `plutil -extract` treats '.' as a KEYPATH SEPARATOR, so asking it for
# com.apple.developer.healthkit makes it walk com -> apple -> developer -> ...
# and find nothing. Every entitlement Apple defines is named that way, so for an
# entitlements file this is the normal case rather than an edge one. The dots
# have to be escaped (Flux Post's release lost a run to this).
#
#   plist_key <file> <literal key name> [raw|json]
plist_key() {
  local file="$1" key="$2" fmt="${3:-raw}"
  plutil -extract "${key//./\\.}" "$fmt" -o - "$file" 2>/dev/null || echo ""
}

# Run something slow that writes to a LOG, with a heartbeat and two ceilings.
#
# A release step that hangs is worse than one that fails, and `xcodebuild archive`
# hangs in a way that is invisible from outside: its output is redirected to a
# file, so the job produces nothing for as long as the build takes and a stall
# looks exactly like a slow compile. So progress is measured by the LOG GROWING
# and by the process tree doing work, not by the clock — an idle ceiling catches a
# stall in minutes without ever cutting short a build that is compiling, which a
# pure wall-clock ceiling cannot do.
#
#   run_bounded_log <idle-seconds> <ceiling-seconds> <log> <label> <cmd...>
#     124 = killed for being idle    125 = killed at the ceiling
#
# Callers must use `if ! run_bounded_log`: a bare call would trip `set -e` before
# the caller could explain what happened. bash 3.2 is the only bash on the build
# machine, so nothing here uses a newer feature.
working_below() {
  local kid
  for kid in $(pgrep -P "$1" 2>/dev/null); do
    [ -n "$(pgrep -P "$kid" 2>/dev/null)" ] && return 0
  done
  return 1
}

# The CPU the process tree has burned, as an opaque STRING rather than a number.
# Comparing it with the previous sample answers "did anything compute since last
# time" without parsing MM:SS.ss, and a hung xcodebuild's stays identical.
tree_cpu() {
  ps -o time= -p "$1" $(pgrep -P "$1" 2>/dev/null | tr '\n' ' ') 2>/dev/null | tr -d ' \n'
}

run_bounded_log() {
  local idle="$1" ceiling="$2" log="$3" label="$4"
  shift 4
  : > "$log"
  "$@" &
  local pid=$! waited=0 idled=0 last=0 size=0 cpu="" lastcpu=""
  while kill -0 "$pid" 2>/dev/null; do
    sleep 15
    waited=$((waited + 15))
    size="$(wc -c < "$log" 2>/dev/null | tr -d ' ')"
    [ -n "$size" ] || size=0
    cpu="$(tree_cpu "$pid")"
    if [ "$size" -gt "$last" ] || working_below "$pid" || [ "$cpu" != "$lastcpu" ]; then
      idled=0
      last="$size"
      lastcpu="$cpu"
    else
      idled=$((idled + 15))
    fi
    if (( idled >= idle )); then
      printf '  !! %s has written nothing for %ds — killing it\n' "$label" "$idled"
      kill -TERM "$pid" 2>/dev/null || true
      sleep 3
      kill -KILL "$pid" 2>/dev/null || true
      wait "$pid" 2>/dev/null || true
      return 124
    fi
    if (( waited >= ceiling )); then
      printf '  !! %s has run for %ds — killing it\n' "$label" "$waited"
      kill -TERM "$pid" 2>/dev/null || true
      sleep 3
      kill -KILL "$pid" 2>/dev/null || true
      wait "$pid" 2>/dev/null || true
      return 125
    fi
    if (( waited % 60 == 0 )); then
      printf '  … %s, %dm elapsed, %s bytes of log\n' "$label" "$((waited / 60))" "$size"
    fi
  done
  wait "$pid"
}

# The device agent runs a step with a minimal PATH, so the tools this build needs
# are named rather than assumed.
export PATH="/opt/homebrew/bin:/usr/local/bin:$PATH"

BUNDLE_ID="${HB_BUNDLE_ID:-ee.klemens.healthbeat}"
TEAM_ID="${HB_TEAM_ID:-MDR86YLBVY}"
SCHEME="${HB_SCHEME:-Health Beat}"
PROJECT="${HB_PROJECT:-Health Beat.xcodeproj}"

# A release consumes the identity allocated when its Platform run was created.
# Validate before signing or spending time on an archive.
VERSION="$(bash scripts/ci/read-version.sh --release)"
BUILD_NUMBER="$(bash scripts/ci/read-build-number.sh --release)"
PLIST_SRC="Sources/HealthBeat/Resources/Info.plist"
WIDGET_PLIST="Sources/HealthBeatWidgets/WidgetInfo.plist"
APP_ENTITLEMENTS="Sources/HealthBeat/Resources/HealthBeat.entitlements"
# Exported by VALUE, not by name: `export HB_BUNDLE_ID` on a variable the job did
# not set exports an EMPTY one, and every .mjs here reads `process.env.X || <default>`
# — so an empty value silently becomes the default and the run provisions the wrong
# app while the pipeline log shows the right one.
export HB_BUNDLE_ID="$BUNDLE_ID"
export HB_TEAM_ID="$TEAM_ID"

[[ -d "$PROJECT" ]] || die "no $PROJECT in $ROOT — is this the kempu/HealthBeat checkout?"

WORK="$(mktemp -d "${TMPDIR:-/tmp}/hb-ios-release.XXXXXX")"
cleanup() { rm -rf "$WORK"; }
trap cleanup EXIT

# ── Xcode ────────────────────────────────────────────────────────────────────
# THE PLAIN /Applications/Xcode.app FIRST, and that ordering is the point rather
# than tidiness. A machine that also has an Xcode-beta.app sorts it FIRST under
# `sort` — '-' precedes '.' — so taking the first match silently prefers the beta,
# which ships a seed SDK and stamps a seed toolchain into the binary. Found through
# DEVELOPER_DIR rather than xcode-select, which is machine-wide state one command
# away from pointing at the Command Line Tools.
if [[ -z "${DEVELOPER_DIR:-}" ]]; then
  if [[ -d /Applications/Xcode.app/Contents/Developer ]]; then
    DEVELOPER_DIR=/Applications/Xcode.app/Contents/Developer
  else
    while IFS= read -r candidate; do
      [[ -d "$candidate/Contents/Developer" ]] || continue
      case "$(basename "$candidate")" in *beta*|*Beta*) continue ;; esac
      DEVELOPER_DIR="$candidate/Contents/Developer"
      break
    done < <(find /Applications -maxdepth 1 -name 'Xcode*.app' 2>/dev/null | sort)
  fi
fi
[[ -n "${DEVELOPER_DIR:-}" && -d "$DEVELOPER_DIR" ]] || die "no Xcode found under /Applications.
  xcode-select on this machine points at $(xcode-select -p 2>/dev/null || echo 'nothing'),
  which is why this looks for Xcode itself rather than trusting it."
export DEVELOPER_DIR
say "Xcode: $(xcodebuild -version | tr '\n' ' ')  ($DEVELOPER_DIR)"

# ── guard 1: the OS this machine runs ────────────────────────────────────────
# Xcode stamps the build machine's OS build into every binary as
# BuildMachineOSBuild, and Apple's ingestion refuses any App Store binary built on
# an unreleased OS. It reports that as ITMS-90111 "Unsupported SDK or Xcode
# version" — the SAME code it uses for a genuinely stale Xcode, so it reads as a
# toolchain problem and sends you looking in the wrong place — and it reports it BY
# MAIL, after processing, with the build number already spent.
#
# The pipeline lists every Mac that holds the team's Apple Distribution key; this
# guard is what stops one that has moved onto a seed since.
#
# Apple's seed builds look like <major><letter>5<nnn><letter>: 26A5406e, 24A5408d.
# A shipping build has no such 5-block: 25F84, 23G82.
OS_BUILD="$(sw_vers -buildVersion)"
IS_SEED_OS=0
[[ "$OS_BUILD" =~ ^[0-9]+[A-Z]5[0-9]{3}[a-z]$ ]] && IS_SEED_OS=1
if [[ "$IS_SEED_OS" == "1" && "${HB_ALLOW_SEED_OS:-0}" != "1" ]]; then
  die "this machine runs a SEED macOS ($OS_BUILD).
  Build on a machine running a released macOS.
  Refusing here costs seconds; refusing after the upload costs a build number that
  can never be reused."
fi
if [[ "$IS_SEED_OS" == "1" ]]; then
  # Say what is true. Printing "released" here because a flag was set is how a
  # rehearsal gets mistaken for a release in a run log somebody reads later.
  say "macOS $(sw_vers -productVersion) ($OS_BUILD) — A SEED BUILD, allowed only because
  HB_ALLOW_SEED_OS=1. Apple WILL refuse the upload as ITMS-90111; this is for
  rehearsing the build, not for releasing."
else
  say "macOS $(sw_vers -productVersion) ($OS_BUILD) — released"
fi

# ── guard 2: the iOS SDK ─────────────────────────────────────────────────────
SDK_VERSION="$(xcodebuild -showsdks 2>/dev/null | sed -n 's/.*-sdk iphoneos\([0-9.]*\).*/\1/p' | sort -V | tail -1)"
[[ -n "$SDK_VERSION" ]] || die "this Xcode exposes no iphoneos SDK."
SDK_MAJOR="${SDK_VERSION%%.*}"
MIN_SDK="${HB_MIN_IOS_SDK:-26}"
[[ "$SDK_MAJOR" -ge "$MIN_SDK" ]] || die "iOS SDK $SDK_VERSION is older than the $MIN_SDK Apple has
  required since 2026-04-28. An upload built against it fails the same way and at
  the same cost as a seed OS. Update Xcode on this machine."
say "iOS SDK $SDK_VERSION"

# ── guard 3: the tools ───────────────────────────────────────────────────────
command -v node >/dev/null || die "no node on PATH, and every App Store Connect call in
  this release goes through scripts/ci/*.mjs.
  PATH is: $PATH"
say "node $(node --version)"

# ── guard 4: the export-compliance answer ────────────────────────────────────
# WITHOUT THIS KEY THE RELEASE SILENTLY NEVER HAPPENS. Every upload lands in App
# Store Connect as "Missing Compliance" and waits for somebody to tick a box: the
# build processes, reports VALID, and is still not installable by any tester, while
# every step here reports success. It is asserted in the SOURCE plist before the
# archive and again in the built artefact afterwards.
#
# It is deliberately NOT defaulted. Whether an app's encryption is exempt is a
# declaration about that app under export law, not a value a build script gets to
# invent.
grep -q 'ITSAppUsesNonExemptEncryption' "$PLIST_SRC" || die "$PLIST_SRC does not answer
  ITSAppUsesNonExemptEncryption, so every build this produces would land at Apple as
  'Missing Compliance' and reach no tester, while this script reported success.

  Add ONE of these to that plist, whichever is true of Health Beat:

    <key>ITSAppUsesNonExemptEncryption</key><false/>
      — the app's encryption is exempt (only HTTPS/TLS provided by the OS, or
        encryption limited to authentication, digital signatures or copy protection).

    <key>ITSAppUsesNonExemptEncryption</key><true/>
      — it is not exempt, which also needs <key>ITSEncryptionExportComplianceCode</key>
        with the code Apple issued, or a year-end self-classification report."

# ── guard 5: the entitlements the app signs with ─────────────────────────────
# Health Beat declares nothing that differs between a development and a release
# build, so the release signs with the tracked file the app target names. It must
# still be there and still ask for HealthKit: without it the signed app reads no
# health data at all.
[[ -f "$APP_ENTITLEMENTS" ]] || die "$APP_ENTITLEMENTS is missing; the app target signs with it."
[[ "$(plist_key "$APP_ENTITLEMENTS" 'com.apple.developer.healthkit')" == "true" ]] || die "$APP_ENTITLEMENTS
  no longer asks for com.apple.developer.healthkit, so the release could not read Apple Health."
say "entitlements: $APP_ENTITLEMENTS"

# ── guard 5b: every shipping bundle derives its version ──────────────────────
# THE BUILD NUMBER IS ONLY A BUILD NUMBER IF IT REACHES THE BINARY. Setting
# CURRENT_PROJECT_VERSION does nothing for a target whose Info.plist writes
# CFBundleVersion as a literal — the setting is applied, the build succeeds, and the
# app ships as version 1 for ever. Apple takes the first such upload and refuses
# every one after it with "bundle version must be higher", each time after a full
# archive.
#
# Both targets here write their own Info.plist (GENERATE_INFOPLIST_FILE = NO), so
# each plist must REFERENCE the build settings — $(CURRENT_PROJECT_VERSION) and
# $(MARKETING_VERSION) — rather than carry a literal, which would silently outrank
# everything this release computes.
for plist in "$PLIST_SRC" "$WIDGET_PLIST"; do
  [[ -f "$plist" ]] || die "$plist is missing; a shipping target reads its Info.plist from it."
  for pair in 'CFBundleVersion:$(CURRENT_PROJECT_VERSION)' 'CFBundleShortVersionString:$(MARKETING_VERSION)'; do
    key="${pair%%:*}"
    want="${pair#*:}"
    got="$(plutil -extract "$key" raw -o - "$plist" 2>/dev/null || echo '')"
    [[ "$got" == "$want" ]] || die "$plist writes $key as '$got', not $want.

  A literal silently outranks everything this release computes: the build number
  allocated by Platform is applied as CURRENT_PROJECT_VERSION, the build succeeds,
  and the binary still says '$got'. Apple accepts the first such upload and refuses
  every one after it — after a full archive each time."
  done
done
say "version keys: both shipping plists take them from the build settings"

# ── guard 6: the app icon is opaque ──────────────────────────────────────────
# Apple refuses an App Store icon that carries an alpha channel — ITMS-90717,
# "Invalid large app icon … can't be transparent or contain an alpha channel" — and
# altool only says so at --validate-app, which is a full archive and export later.
#
# The trap is that the icon looks perfect everywhere else: an exporter often writes
# the artwork pre-masked, with the rounded corners cut out as real transparency, and
# Xcode, the simulator and the device all render it happily. iOS applies its OWN
# corner mask, so the shipped icon has to be a full-bleed opaque square and those
# corners are never seen.
#
# sips is used rather than anything installed, so this guard cannot itself be the
# thing that is missing on a build machine.
while IFS= read -r icon; do
  [[ -f "$icon" ]] || continue
  if [[ "$(sips -g hasAlpha "$icon" 2>/dev/null | awk '/hasAlpha/{print $2}')" == "yes" ]]; then
    die "$icon has an alpha channel, and Apple refuses an App Store icon that does
  (ITMS-90717). altool would catch it, but only after a full archive, export and
  upload attempt.

  Flatten it onto an opaque background — iOS masks the corners itself, so nothing
  visible is lost. Do NOT simply drop the channel: that leaves the transparent
  corners black."
  fi
  say "app icon: opaque $(sips -g pixelWidth "$icon" 2>/dev/null | awk '/pixelWidth/{print $2}')px  ($icon)"
done < <(find Sources/HealthBeat/Resources/Assets.xcassets/AppIcon.appiconset -maxdepth 1 -name '*.png' 2>/dev/null)

# ── DerivedData, kept OUTSIDE the checkout ───────────────────────────────────
# Beside the checkout, in the run's own directory, which goes when the run ends.
#
# DerivedData is named rather than left to Xcode's default, and that is a FIX rather
# than tidiness: on this build machine ~/Library/Developer/Xcode/DerivedData is a
# SYMLINK into an APFS build image another project mounts, and with that volume
# unmounted the link dangles and xcodebuild stops in Build Preparation with
# "Couldn't create workspace arena folder …: The file 'Xcode' couldn't be saved in
# the folder 'Developer'" — a Cocoa message that names a folder which plainly exists
# and never mentions the link that does not.
HB_CI_HOME="${HB_CI_HOME:-$(dirname "$ROOT")/hb-ci}"
DERIVED_DATA="${HB_DERIVED_DATA:-$HB_CI_HOME/derived-ios}"
mkdir -p "$DERIVED_DATA" || die "cannot create $DERIVED_DATA, where this build keeps its
  DerivedData. HB_DERIVED_DATA points it somewhere else."

XCODE_DEFAULT_DD="$HOME/Library/Developer/Xcode/DerivedData"
if [[ -L "$XCODE_DEFAULT_DD" && ! -d "$XCODE_DEFAULT_DD" ]]; then
  printf '  note: %s points at %s, which is not mounted.\n' \
    "$XCODE_DEFAULT_DD" "$(readlink "$XCODE_DEFAULT_DD")" >&2
  printf '        This build does not use it, but anything on this machine that does\n' >&2
  printf '        will fail until that volume is back or the link is removed.\n' >&2
fi

# ── version and build number ─────────────────────────────────────────────────
# Apple may reject an already-used allocation, but cannot renumber this release.
say "checking the allocated build number against App Store Connect"
CHECKED_BUILD="$(node scripts/ci/resolve-build-number.mjs "$VERSION" "$BUILD_NUMBER")"
[[ "$CHECKED_BUILD" == "$BUILD_NUMBER" ]] || die "App Store verification changed Platform's allocated build number."
say "Health Beat $VERSION ($BUILD_NUMBER) from $(git rev-parse --short HEAD)"

# ── signing ──────────────────────────────────────────────────────────────────
say "resolving the App Store provisioning profiles (app + widget extension)"
PROFILE_ENV="$WORK/profile.env"
node scripts/ci/appstore-profile.mjs "$PROFILE_ENV"
# shellcheck disable=SC1090
source "$PROFILE_ENV"
: "${HB_PROFILE_UUID:?appstore-profile.mjs wrote no profile uuid}"
: "${HB_SIGNING_IDENTITY:?appstore-profile.mjs wrote no signing identity}"
: "${HB_PROFILE_MAP:?appstore-profile.mjs wrote no profile map}"

say "stamping the signing, entitlements and version settings onto the Release targets"
node scripts/ci/patch-project-signing.mjs \
  "$TEAM_ID" "$HB_SIGNING_IDENTITY" "$VERSION" "$BUILD_NUMBER" "$HB_PROFILE_MAP"

ARCHIVE="$WORK/HealthBeat.xcarchive"
ARCHIVE_LOG="$WORK/archive.log"
say "archiving"
do_archive() {
  # NO BUILD SETTINGS ON THIS COMMAND LINE, deliberately. `xcodebuild FOO=bar`
  # applies to EVERY TARGET IN THE BUILD GRAPH, and the app and the widget must be
  # signed with DIFFERENT provisioning profiles. Everything this release overrides
  # is stamped onto each Release configuration above instead.
  xcodebuild archive \
    -project "$PROJECT" \
    -scheme "$SCHEME" \
    -configuration Release \
    -destination 'generic/platform=iOS' \
    -archivePath "$ARCHIVE" \
    -derivedDataPath "$DERIVED_DATA" \
    > "$ARCHIVE_LOG" 2>&1
}
archive_status=0
run_bounded_log "${HB_ARCHIVE_IDLE_TIMEOUT:-900}" "${HB_ARCHIVE_TIMEOUT:-5400}" \
  "$ARCHIVE_LOG" "archiving" do_archive || archive_status=$?
tail -40 "$ARCHIVE_LOG"
if (( archive_status == 124 )); then
  die "the archive wrote nothing for ${HB_ARCHIVE_IDLE_TIMEOUT:-900}s and was killed. Its
  last lines are above, and where they stop is the whole diagnosis. A build blocked on
  a keychain authorisation dialog looks exactly like this — nobody is at this machine
  to click it. Confirm with: pgrep -lf SecurityAgent"
fi
if (( archive_status == 125 )); then
  die "the archive ran for ${HB_ARCHIVE_TIMEOUT:-5400}s without finishing and was killed;
  its last lines are above. It was still writing output, so this is a genuinely slow or
  looping build rather than a stall."
fi
if (( archive_status != 0 )); then
  die "the archive failed (status $archive_status); its last 40 lines are above.
  The full log is $ARCHIVE_LOG, which this script's EXIT trap is about to remove —
  copy it out now if you need it."
fi
[[ -d "$ARCHIVE" ]] || die "the archive step reported success but produced no $ARCHIVE."

# ── export ───────────────────────────────────────────────────────────────────
EXPORT_DIR="$WORK/export"
node scripts/ci/write-export-options.mjs "$WORK/ExportOptions.plist" "$TEAM_ID" "$HB_PROFILE_MAP"
say "exporting"
# NO -derivedDataPath HERE, and it is not an oversight. The export does not build,
# and xcodebuild refuses the flag without a target to apply it to: "The flag -scheme,
# -testProductsPath, or -xctestrun is required when specifying -derivedDataPath" —
# exit 64, after a successful archive.
xcodebuild -exportArchive \
  -archivePath "$ARCHIVE" \
  -exportOptionsPlist "$WORK/ExportOptions.plist" \
  -exportPath "$EXPORT_DIR" \
  | tail -20

IPA="$(find "$EXPORT_DIR" -maxdepth 1 -name '*.ipa' | head -1)"
[[ -n "$IPA" && -f "$IPA" ]] || die "the export produced no .ipa in $EXPORT_DIR."
say "exported $(basename "$IPA") ($(du -h "$IPA" | cut -f1))"

# ── verify the ARTEFACT, not the config meant to produce it ──────────────────
# The checkout is kept between runs, so a stale bundle can carry an older stamp, and
# a build setting being right does not make the binary right. Everything below is
# read back out of the .ipa that is about to be uploaded.
say "checking the artefact"
UNPACKED="$WORK/unpacked"
mkdir -p "$UNPACKED"
unzip -q -o "$IPA" -d "$UNPACKED"
APP="$(find "$UNPACKED/Payload" -maxdepth 1 -name '*.app' | head -1)"
[[ -n "$APP" ]] || die "no .app inside the .ipa."
INFO="$APP/Info.plist"

plv() { plutil -extract "$1" raw -o - "$INFO" 2>/dev/null || echo ""; }
expect() {
  local key="$1" want="$2" got
  got="$(plv "$key")"
  [[ "$got" == "$want" ]] || die "the built app has $key='$got', expected '$want'."
  printf '  %-32s %s\n' "$key" "$got"
}

expect CFBundleIdentifier "$BUNDLE_ID"
expect CFBundleShortVersionString "$VERSION"
expect CFBundleVersion "$BUILD_NUMBER"

COMPLIANCE="$(plv ITSAppUsesNonExemptEncryption)"
[[ -n "$COMPLIANCE" ]] || die "the built app carries no ITSAppUsesNonExemptEncryption, so this
  upload would land as 'Missing Compliance' and reach no tester. It is in $PLIST_SRC
  but did not survive into the binary."
printf '  %-32s %s\n' "ITSAppUsesNonExemptEncryption" "$COMPLIANCE"

# SIRI TEXT. App Store processing refuses App Intents text that names Apple
# (ITMS-90626) only after the upload, when the build number is already spent.
node scripts/ci/check-app-intents.mjs "$APP" || die "the App Intents text above would be refused by Apple."

STAMPED_OS="$(plv BuildMachineOSBuild)"
if [[ "$STAMPED_OS" =~ ^[0-9]+[A-Z]5[0-9]{3}[a-z]$ ]]; then
  die "the binary is stamped BuildMachineOSBuild=$STAMPED_OS, a SEED macOS build. Apple
  will refuse it as ITMS-90111 after the upload has already spent build number
  $BUILD_NUMBER. This machine reports $OS_BUILD, so the archive is stale — it was
  built by a different machine and kept in the checkout."
fi
printf '  %-32s %s\n' "BuildMachineOSBuild" "$STAMPED_OS"
printf '  %-32s %s\n' "DTSDKName" "$(plv DTSDKName)"

# THE ENTITLEMENTS, READ OUT OF THE SIGNATURE. HealthKit and its clinical-records
# access are granted by the PROFILE; a build signed without them installs, asks
# for nothing and syncs nothing, and neither Apple nor the app says why.
codesign -d --entitlements - --xml "$APP" 2>/dev/null > "$WORK/entitlements.plist" \
  || die "could not read the entitlements back out of the signed app."
HEALTHKIT="$(plist_key "$WORK/entitlements.plist" 'com.apple.developer.healthkit')"
[[ "$HEALTHKIT" == "true" ]] || die "the SIGNED app carries no HealthKit entitlement
  (com.apple.developer.healthkit='$HEALTHKIT'). Check that the App ID $BUNDLE_ID still has
  the HealthKit capability at Apple."
HEALTH_ACCESS="$(plist_key "$WORK/entitlements.plist" 'com.apple.developer.healthkit.access' json)"
[[ "$HEALTH_ACCESS" == *health-records* ]] || die "the SIGNED app carries healthkit.access='$HEALTH_ACCESS',
  without health-records, so it cannot read medications and other clinical records.
  Check that the App ID $BUNDLE_ID has HealthKit's Clinical Health Records enabled."
BG_DELIVERY="$(plist_key "$WORK/entitlements.plist" 'com.apple.developer.healthkit.background-delivery')"
[[ "$BG_DELIVERY" == "true" ]] || die "the SIGNED app carries no HealthKit background delivery,
  so it would sync only while open."
printf '  %-32s %s\n' "healthkit" "$HEALTHKIT, access $HEALTH_ACCESS, background $BG_DELIVERY"

# The iCloud entitlements have to have survived too. They are granted by the
# PROFILE, so an App ID that lost the capability produces a build that installs and
# whose iCloud backup silently never works.
ICLOUD="$(plist_key "$WORK/entitlements.plist" 'com.apple.developer.icloud-container-identifiers' json)"
[[ -n "$ICLOUD" && "$ICLOUD" != "[]" ]] || die "the SIGNED app carries no iCloud container
  entitlement, so its settings would quietly stop syncing between devices. Check that
  the App ID $BUNDLE_ID still has the iCloud capability enabled at Apple."
printf '  %-32s %s\n' "icloud-containers" "$ICLOUD"

# The signature has to be a distribution one. An Apple Development signature is what
# automatic signing quietly falls back to, and it archives and exports fine.
AUTHORITY="$(codesign -dvv "$APP" 2>&1 | sed -n 's/^Authority=//p' | head -1)"
[[ "$AUTHORITY" == Apple\ Distribution* ]] || die "the app is signed '$AUTHORITY', not Apple
  Distribution. Automatic signing resolves the team through Xcode's own account
  cache, which a build machine does not have, and falls back to whatever is on disk."
printf '  %-32s %s\n' "signed by" "$AUTHORITY"

# And the embedded profile has to be an App Store one rather than a development or
# ad-hoc profile: get-task-allow false and no device list. Note that Xcode sometimes
# mints its own "iOS Team Store Provisioning Profile" rather than the named one, and
# that is fine — what the profile IS matters, what it is CALLED does not.
check_profile() {
  # TWO STATEMENTS, NOT ONE. bash expands every word of a `local` before it assigns
  # any of them, so `local a="$1" b="$a"` sees an UNBOUND a — and under `set -u` that
  # prints an error, leaves the variable empty, and carries on.
  local bundle_dir="$1" label="$2"
  local plist="$WORK/embedded-$(echo "$label" | tr -c 'A-Za-z0-9' '_').plist"
  security cms -D -i "$bundle_dir/embedded.mobileprovision" > "$plist" 2>/dev/null \
    || die "$label embeds no readable provisioning profile."
  local gta
  gta="$(plutil -extract Entitlements.get-task-allow raw -o - "$plist" 2>/dev/null || echo "")"
  [[ "$gta" == "false" ]] || die "$label has an embedded profile with get-task-allow='$gta';
  an App Store profile has false. This is a development profile."
  if plutil -extract ProvisionedDevices raw -o - "$plist" >/dev/null 2>&1; then
    die "$label embeds a profile carrying a device list, so it is a development or
  ad-hoc profile rather than an App Store one."
  fi
  printf '  %-32s %s\n' "$label" "$(plutil -extract Name raw -o - "$plist" 2>/dev/null) (App Store)"
}
check_profile "$APP" "profile"

# THE WIDGET, because a mis-signed extension fails at INSTALL time on a tester's
# phone rather than at upload — the build is accepted, processed and distributed,
# and then simply will not install.
for ext_id in ${HB_EXTENSION_IDS:-}; do
  ext_dir=""
  while IFS= read -r candidate; do
    [[ "$(plutil -extract CFBundleIdentifier raw -o - "$candidate/Info.plist" 2>/dev/null)" == "$ext_id" ]] || continue
    ext_dir="$candidate"
    break
  done < <(find "$APP/PlugIns" "$APP/Extensions" -maxdepth 1 -name '*.appex' 2>/dev/null)
  [[ -n "$ext_dir" ]] || die "the project declares an extension shipping as $ext_id and a
  profile was minted for it, but no .appex inside the built app carries that bundle
  id. The archive embeds: $(find "$APP/PlugIns" -maxdepth 1 -name '*.appex' 2>/dev/null | xargs -I{} basename {} | tr '\n' ' ')"
  ext_authority="$(codesign -dvv "$ext_dir" 2>&1 | sed -n 's/^Authority=//p' | head -1)"
  [[ "$ext_authority" == Apple\ Distribution* ]] || die "$ext_id is signed '$ext_authority',
  not Apple Distribution."
  ext_build="$(plutil -extract CFBundleVersion raw -o - "$ext_dir/Info.plist" 2>/dev/null || echo "")"
  [[ "$ext_build" == "$BUILD_NUMBER" ]] || die "$ext_id ships CFBundleVersion '$ext_build'
  while the app ships '$BUILD_NUMBER'. iOS requires them to match and Apple refuses the
  upload after processing, by which time the build number is spent."
  check_profile "$ext_dir" "$ext_id"
done

# ── validate, then upload ────────────────────────────────────────────────────
# altool can only read an API key from a FILE, so the .p8 goes to disk for the
# length of these two calls and no longer: 0600 inside a private temp dir that the
# EXIT trap removes. Everything else in this release keeps the key in memory.
: "${HB_ASC_KEY_ID:?HB_ASC_KEY_ID is not set}"
: "${HB_ASC_ISSUER:?HB_ASC_ISSUER is not set}"
: "${HB_ASC_KEY_P8:?HB_ASC_KEY_P8 is not set}"
KEYDIR="$WORK/private_keys"
( umask 077 && node scripts/ci/write-asc-key.mjs "$KEYDIR" )
export API_PRIVATE_KEYS_DIR="$KEYDIR"

# VALIDATE FIRST. A binary Apple would refuse costs nothing to find out about here,
# and everything to find out about after the upload has spent the number.
say "validating with Apple"
xcrun altool --validate-app -f "$IPA" -t ios \
  --apiKey "$HB_ASC_KEY_ID" --apiIssuer "$HB_ASC_ISSUER"

say "uploading"
xcrun altool --upload-app -f "$IPA" -t ios \
  --apiKey "$HB_ASC_KEY_ID" --apiIssuer "$HB_ASC_ISSUER"

# ── TestFlight ───────────────────────────────────────────────────────────────
say "waiting for processing, then handing it to TestFlight"
export HB_BUILD_NUMBER="$BUILD_NUMBER"
export HB_VERSION="$VERSION"
node scripts/ci/appstore-submit.mjs

say "done — Health Beat $VERSION ($BUILD_NUMBER) is on TestFlight"
