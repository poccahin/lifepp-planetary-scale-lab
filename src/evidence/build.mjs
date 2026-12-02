import { execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { closeSync, lstatSync, openSync, readFileSync, readSync } from 'node:fs';
import { resolve } from 'node:path';
import { canonicalize, domainHash, sha256 } from '../canonical.mjs';

const BUILD_DOMAIN = 'lifepp:runtime-build:v1';
const SOURCE_DOMAIN = 'lifepp:runtime-source-manifest:v1';
const GIT_ID = /^(?:[0-9a-f]{40}|[0-9a-f]{64})$/;
const SHA256 = /^sha256:[0-9a-f]{64}$/;

function git(cwd, ...args) {
  return execFileSync('git', ['--no-optional-locks', ...args], { cwd, maxBuffer: 64 * 1024 * 1024 });
}

function cleanTree(cwd) {
  return git(cwd, 'status', '--porcelain=v1', '-z', '--untracked-files=all').length === 0;
}

function executableHash(path) {
  const hash = createHash('sha256');
  const fd = openSync(path, 'r');
  try {
    const buffer = Buffer.allocUnsafe(1024 * 1024);
    for (let length; (length = readSync(fd, buffer)) !== 0;) {
      hash.update(buffer.subarray(0, length));
    }
  } finally {
    closeSync(fd);
  }
  return `sha256:${hash.digest('hex')}`;
}

function isSourcePath(path) {
  return typeof path === 'string' && path.split('/').every((part) => (
    part !== '' && part !== '.' && part !== '..' && part !== '.git'
  ));
}

function sourceDigest(commit, tree, files, project) {
  return domainHash(SOURCE_DOMAIN, { source_commit: commit, source_tree: tree, source_files: files, project });
}

export function captureBuild({ repoDir = process.cwd() } = {}) {
  const cwd = git(repoDir, 'rev-parse', '--show-toplevel').toString().trimEnd();
  const commit = git(cwd, 'rev-parse', 'HEAD').toString().trim();
  const tree = git(cwd, 'rev-parse', `${commit}^{tree}`).toString().trim();
  const objectFormat = git(cwd, 'rev-parse', '--show-object-format').toString().trim();
  if (!['sha1', 'sha256'].includes(objectFormat)) throw new Error('UNSUPPORTED_GIT_OBJECT_FORMAT');

  const sourceClean = cleanTree(cwd);
  let project;
  const sourceFiles = git(cwd, 'ls-tree', '-r', '-z', '--full-tree', commit).toString().split('\0')
    .filter(Boolean).map((entry) => {
      const tab = entry.indexOf('\t');
      const [mode, type, oid] = entry.slice(0, tab).split(' ');
      const path = entry.slice(tab + 1);
      if (tab === -1 || !['100644', '100755'].includes(mode) || type !== 'blob' || !isSourcePath(path)) {
        throw new Error('UNSUPPORTED_BUILD_INPUT');
      }

      let bytes;
      if (sourceClean) {
        const local = resolve(cwd, path);
        if (!lstatSync(local).isFile()) throw new Error(`BUILD_INPUT_NOT_REGULAR_FILE:${path}`);
        bytes = readFileSync(local);
        const worktreeOid = createHash(objectFormat).update(`blob ${bytes.length}\0`).update(bytes).digest('hex');
        if (worktreeOid !== oid) throw new Error(`BUILD_INPUT_DIFFERS_FROM_COMMIT:${path}`);
      } else {
        bytes = git(cwd, 'cat-file', 'blob', oid);
      }

      if (path === 'package.json') {
        const manifest = JSON.parse(bytes);
        if (['dependencies', 'devDependencies', 'peerDependencies', 'optionalDependencies'].some(
          (field) => Object.keys(manifest[field] ?? {}).length > 0,
        )) throw new Error('LOCKED_DEPENDENCY_INVENTORY_REQUIRED');
        project = { name: manifest.name, version: manifest.version, license: manifest.license };
      }
      return { path, mode, file_sha256: sha256(bytes) };
    });

  if (![project?.name, project?.version, project?.license].every((field) => typeof field === 'string' && field)) {
    throw new Error('COMPLETE_PACKAGE_IDENTITY_REQUIRED');
  }
  if (sourceClean && (!cleanTree(cwd) || git(cwd, 'rev-parse', 'HEAD').toString().trim() !== commit)) {
    throw new Error('SOURCE_CHANGED_WHILE_CAPTURING_BUILD');
  }
  const payload = {
    artifact_type: 'LifeppRuntimeBuild',
    artifact_version: '1.0.0',
    claim_label: '[EXP]',
    source_commit: commit,
    source_tree: tree,
    source_clean: sourceClean,
    source_files: sourceFiles,
    source_root: sourceDigest(commit, tree, sourceFiles, project),
    project,
    toolchain: {
      node: process.version,
      versions: process.versions,
      node_executable_sha256: executableHash(process.execPath),
      platform: process.platform,
      architecture: process.arch,
    },
  };
  return { ...payload, build_root: domainHash(BUILD_DOMAIN, payload) };
}

export function verifyBuild(build, current) {
  const { build_root: buildRoot, ...payload } = build;
  if (build.artifact_type !== 'LifeppRuntimeBuild' || build.artifact_version !== '1.0.0'
    || build.claim_label !== '[EXP]' || build.source_clean !== true || current.source_clean !== true) {
    throw new Error('CLEAN_RUNTIME_BUILD_REQUIRED');
  }
  if (!GIT_ID.test(build.source_commit) || !GIT_ID.test(build.source_tree) || !SHA256.test(buildRoot)
    || domainHash(BUILD_DOMAIN, payload) !== buildRoot) throw new Error('BUILD_ROOT_MISMATCH');

  for (const key of ['source_commit', 'source_tree', 'source_root', 'source_files', 'project']) {
    if (canonicalize(build[key]) !== canonicalize(current[key])) throw new Error(`BUILD_SOURCE_MISMATCH:${key}`);
  }
  const toolchain = build.toolchain;
  if (typeof toolchain?.versions?.node !== 'string' || Number(toolchain.versions.node.split('.')[0]) < 22
    || !/^v\d+\.\d+\.\d+(?:-[a-z0-9.-]+)?$/i.test(toolchain.node)
    || toolchain.node !== `v${toolchain.versions.node}`
    || !SHA256.test(toolchain.node_executable_sha256)
    || typeof toolchain.platform !== 'string' || typeof toolchain.architecture !== 'string'
    || Object.values(toolchain.versions).some((version) => typeof version !== 'string')) {
    throw new Error('BUILD_TOOLCHAIN_INVALID');
  }
  if (canonicalize(toolchain) !== canonicalize(current.toolchain)) throw new Error('BUILD_RUNTIME_BYTES_MISMATCH');
  return build;
}
