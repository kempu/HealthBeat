// Platform allocates release identities. These helpers only validate and consume them.
import fs from 'node:fs';
import { fileURLToPath, pathToFileURL } from 'node:url';

export const MAX_BUILD_NUMBER = 2100000000;
const numericVersion = /^(?:0|[1-9][0-9]*)(?:\.(?:0|[1-9][0-9]*)){0,2}$/;

export function validateReleaseValues(version, build) {
  if (typeof version !== 'string' || version.length > 32 || version.trim() !== version || !numericVersion.test(version)) {
    throw new Error('PC_RELEASE_VERSION must contain 1–3 numeric components without spaces or leading zeros.');
  }
  if (typeof build !== 'string' || build.trim() !== build || !/^[1-9][0-9]*$/.test(build) || BigInt(build) > BigInt(MAX_BUILD_NUMBER)) {
    throw new Error(`PC_RELEASE_BUILD must be a positive decimal integer no greater than ${MAX_BUILD_NUMBER}.`);
  }
  return { version, build };
}

function projectSetting(project, name) {
  const expression = new RegExp(`^\\s*${name}\\s*=\\s*"?([^";]+)"?\\s*;`, 'gm');
  const values = [...new Set([...project.matchAll(expression)].map((match) => match[1].trim()))];
  if (values.length !== 1) throw new Error(`Local Xcode configurations must declare one consistent ${name}.`);
  return values[0];
}

export function readReleaseInputs({ env = process.env, release = false, projectPath } = {}) {
  const hasVersion = Object.hasOwn(env, 'PC_RELEASE_VERSION');
  const hasBuild = Object.hasOwn(env, 'PC_RELEASE_BUILD');
  if (release || hasVersion || hasBuild) {
    if (!hasVersion || !hasBuild) {
      throw new Error('Release builds require both PC_RELEASE_VERSION and PC_RELEASE_BUILD allocated by Platform Releases.');
    }
    return { ...validateReleaseValues(env.PC_RELEASE_VERSION, env.PC_RELEASE_BUILD), source: 'platform' };
  }
  const path = projectPath ?? env.HB_PBXPROJ ?? fileURLToPath(new URL('../../Health Beat.xcodeproj/project.pbxproj', import.meta.url));
  const project = fs.readFileSync(path, 'utf8');
  return {
    ...validateReleaseValues(projectSetting(project, 'MARKETING_VERSION'), projectSetting(project, 'CURRENT_PROJECT_VERSION')),
    source: 'local',
  };
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  try {
    const [field, ...flags] = process.argv.slice(2);
    if (!['version', 'build', 'json'].includes(field) || flags.some((flag) => flag !== '--release')) {
      throw new Error('Usage: release-version.mjs <version|build|json> [--release]');
    }
    const result = readReleaseInputs({ release: flags.includes('--release') });
    process.stdout.write(field === 'json' ? JSON.stringify(result) : result[field]);
  } catch (error) {
    console.error(`release-version: ${error.message}`);
    process.exitCode = 1;
  }
}
