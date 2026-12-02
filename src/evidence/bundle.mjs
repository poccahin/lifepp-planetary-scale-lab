import { readFile } from 'node:fs/promises';
import { join } from 'node:path';
import { canonicalJson, domainHash } from '../canonical.mjs';
import { verifyBuild } from './build.mjs';

const BUNDLE_DOMAIN = 'lifepp:runtime-evidence-bundle:v1';
const SBOM_DOMAIN = 'lifepp:runtime-sbom:v1';

export function createBundle(build) {
  const { project, toolchain } = build;
  const applicationRef = `pkg:npm/${encodeURIComponent(project.name)}@${encodeURIComponent(project.version)}`;
  const nodeRef = `pkg:generic/node@${toolchain.versions.node}`;
  const sbom = {
    bomFormat: 'CycloneDX',
    specVersion: '1.6',
    version: 1,
    metadata: {
      component: {
        'bom-ref': applicationRef,
        type: 'application',
        name: project.name,
        version: project.version,
        purl: applicationRef,
        licenses: [{ license: { id: project.license } }],
        properties: [
          { name: 'lifepp:claim_label', value: '[EXP]' },
          { name: 'lifepp:build_root', value: build.build_root },
          { name: 'lifepp:scope', value: 'JavaScript application and Node runtime; bundled Node libraries reported in build.json' },
        ],
      },
    },
    components: [{
      'bom-ref': nodeRef,
      type: 'application',
      name: 'Node.js',
      version: toolchain.versions.node,
      purl: nodeRef,
      hashes: [{ alg: 'SHA-256', content: toolchain.node_executable_sha256.slice('sha256:'.length) }],
      properties: [{ name: 'lifepp:claim_label', value: '[EXP]' }],
    }],
    dependencies: [{ ref: applicationRef, dependsOn: [nodeRef] }],
  };
  const payload = {
    artifact_type: 'LifeppRuntimeEvidenceBundle',
    artifact_version: '1.0.0',
    claim_label: '[EXP]',
    source_commit: build.source_commit,
    source_root: build.source_root,
    build_root: build.build_root,
    sbom_root: domainHash(SBOM_DOMAIN, sbom),
    integrity_scope: 'COMMIT_AND_LOCAL_RUNTIME_BYTES',
    runtime_distribution_attestation: 'NOT_SUPPLIED',
    executor_attestation: 'NOT_SUPPLIED',
  };
  const index = { ...payload, bundle_root: domainHash(BUNDLE_DOMAIN, payload) };
  return { index, sbom, build };
}

export async function readCanonical(path) {
  const raw = await readFile(path, 'utf8');
  const artifact = JSON.parse(raw);
  if (!artifact || typeof artifact !== 'object' || Array.isArray(artifact) || raw !== canonicalJson(artifact)) {
    throw new Error(`NON_CANONICAL_EVIDENCE:${path}`);
  }
  return artifact;
}

export async function readBundle(directory, current) {
  const [index, sbom, build] = await Promise.all([
    readCanonical(join(directory, 'bundle.json')),
    readCanonical(join(directory, 'sbom.cdx.json')),
    readCanonical(join(directory, 'build.json')),
  ]);
  verifyBuild(build, current);
  const expected = createBundle(build);
  if (canonicalJson(index) !== canonicalJson(expected.index) || canonicalJson(sbom) !== canonicalJson(expected.sbom)) {
    throw new Error('BUILD_BUNDLE_OR_SBOM_MISMATCH');
  }
  return { index, sbom, build };
}
