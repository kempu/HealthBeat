# Releasing Health Beat to TestFlight

Everything in this directory turns a commit of `kempu/HealthBeat` into a build the
internal TestFlight testers can install, without a person opening Xcode.

It is driven by the Platform pipeline **"Release Health Beat to TestFlight"** in
project `HBDROID` (the Health Beat project, which also releases the Android app).
It runs on every push to `main` and by hand. The pipeline is the entry point; this
directory is what it runs.

    scripts/ci/read-version.sh           validates the Platform release version
    scripts/ci/read-build-number.sh      validates the Platform release build number
    scripts/ci/build-ios.sh              the whole release, in order
    scripts/ci/asc-api.mjs               App Store Connect: JWT signer + fetch wrapper
    scripts/ci/resolve-build-number.mjs  the version and build, checked against Apple
    scripts/ci/appstore-profile.mjs      certificates + App Store provisioning profiles
    scripts/ci/patch-project-signing.mjs stamps signing/version onto the Release targets
    scripts/ci/write-export-options.mjs  ExportOptions.plist, one entry per bundle
    scripts/ci/check-app-intents.mjs     refuses Siri text Apple would reject (ITMS-90626)
    scripts/ci/write-asc-key.mjs         puts the .p8 on disk, for altool only
    scripts/ci/appstore-submit.mjs       everything after the upload

The scripts are Flux Post's (`kempu/Flux`), adapted; the reasoning behind each trap
they guard against is written beside the code.

## What is specific to Health Beat

**Two bundles are signed.** The app (`ee.klemens.healthbeat`) embeds the widget
extension (`ee.klemens.healthbeat.widgets`). Each has its own App ID and App Store
profile; `appstore-profile.mjs` reads the list from the Xcode project, so a target
added later is provisioned by the build that adds it.

**HealthKit is granted by the profile.** The app signs with the tracked
`Sources/HealthBeat/Resources/HealthBeat.entitlements` (HealthKit with background
delivery and clinical health records, iCloud). A profile minted before a capability
was enabled lacks it for ever, so `appstore-profile.mjs` replaces any profile that
does not grant `REQUIRED_ENTITLEMENTS` and stops the run when a fresh one still does
not. `build-ios.sh` reads the entitlements back out of the signed app. Keep
`REQUIRED_ENTITLEMENTS` in step with the entitlements file.

**One version for both apps.** Version and build come from the project's
"Health Beat" release scheme, shared with the Android release: Platform allocates
`PC_RELEASE_VERSION` and `PC_RELEASE_BUILD` when the run is created, and the
scripts stamp both unchanged onto the app and widget Release configurations.
`resolve-build-number.mjs` refuses the run before anything is built when Apple
already holds that build number at that version, or a higher version than the one
allocated. Raise the scheme's version or build counter on the Releases tab and
start a new run; the archive is never renumbered.

**The export-compliance answer is `false`.** `ITSAppUsesNonExemptEncryption` is in
`Sources/HealthBeat/Resources/Info.plist`. Health Beat encrypts only through the
operating system: HTTPS through URLSession, and AES-GCM from CryptoKit for the
export files it keeps on the device (`DumpCrypto.swift`). If the app ever
implements encryption of its own, a person has to revisit that answer. Without the
key every upload lands as "Missing Compliance" and reaches no tester.

**Siri text must not name Apple.** App Store processing rejects a build whose App
Intents titles, descriptions or phrases contain "Apple" (ITMS-90626), after the
upload has passed validation and spent its build number. `check-app-intents.mjs`
reads that text out of the built app and every extension before the upload and
stops the run naming each string. Write "health data", not "Apple Health data".

**Uploading is not releasing.** `appstore-submit.mjs` waits for the build to reach
VALID, writes What to Test, puts it in the internal group (`HB_TESTFLIGHT_GROUP`)
and adds the testers in `HB_TESTFLIGHT_TESTERS` on every run. App Store review is
off unless `HB_APPSTORE_SUBMIT=true`.

## Which Mac

Any Mac in the pipeline's list that is taking work: each holds the team's Apple
Distribution key in its login keychain and reports Xcode 27 and Node 22. The key
never travels with a job. `build-ios.sh` refuses a seed macOS (Apple refuses an
App Store binary built on one, as ITMS-90111) and an iOS SDK below 26.

## Environment

| variable | |
| --- | --- |
| `HB_ASC_KEY_ID` / `HB_ASC_ISSUER` / `HB_ASC_KEY_P8` | App Store Connect App Manager key (`vlt/pod/appstore/submit-key`, shared use-only) |
| `HB_TEAM_ID` | `MDR86YLBVY` |
| `HB_BUNDLE_ID` | `ee.klemens.healthbeat` |
| `HB_TESTFLIGHT_GROUP` / `HB_TESTFLIGHT_TESTERS` | internal group, and who is in it |
| `HB_RELEASE_NOTES` | What to Test (at most 4000 characters) |
| `HB_APPSTORE_SUBMIT` | `true` carries on into App Store review |
| `PC_RELEASE_VERSION` / `PC_RELEASE_BUILD` | allocated by Platform |
| `HB_CI_HOME` | where DerivedData goes; defaults beside the checkout |

## Running it by hand

On a Mac with the team's Apple Distribution key, with the variables above set:

    bash scripts/ci/build-ios.sh

The tests: `node --test scripts/ci/tests/*.mjs`.
