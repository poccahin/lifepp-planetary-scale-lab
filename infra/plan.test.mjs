import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { canonicalJson, domainHash } from "../src/canonical.mjs";

const entry = fileURLToPath(new URL("./plan.mjs", import.meta.url));
const fixtureImage = `registry.invalid/lifepp/runtime@sha256:${"0".repeat(64)}`;
const regions = new Map([
  ["us-west", "us-west-2"], ["london", "eu-west-2"], ["singapore", "ap-southeast-1"]
]);

function run(region, image = fixtureImage, ...args) {
  return execFileSync(process.execPath, [entry, region, image, ...args], { encoding: "utf8", stdio: "pipe" });
}

test("regional plans produce distinct canonical roots and deny network exposure", () => {
  const planRoots = new Set();
  for (const [region, providerRegion] of regions) {
    const raw = run(region);
    const plan = JSON.parse(raw);
    const { plan_root: root, ...payload } = plan;
    planRoots.add(root);
    assert.equal(raw, canonicalJson(plan));
    assert.equal(root, domainHash("lifepp:infra:regional-candidate:v1", payload));
    assert.equal(plan.profile.provider_region, providerRegion);
    assert.equal(plan.observed_resource_status, "UNVERIFIED");
    assert.equal(plan.evaluated_online_capacity, null);
    for (const field of ["deployment_approved", "protocol_finality_proved", "transaction_submission",
      "funding_enabled", "asset_execution_enabled"]) assert.equal(plan[field], false);
    assert.equal(plan.asset_recovery_executor, "DISARMED");
    const planCost = plan.monthly_cost_usd;
    assert.equal(Number(Object.values(planCost.components).reduce((sum, component) => sum + component, 0).toFixed(2)),
      planCost.subtotal);
    assert.equal(planCost.budget_with_30_percent_reserve, Number((planCost.subtotal * 1.3).toFixed(2)));
    const items = plan.manifests.items;
    assert.deepEqual(JSON.parse(run(region, fixtureImage, "--manifest")), plan.manifests);
    const namespaceNames = items.filter((item) => item.kind === "Namespace").map((item) => item.metadata.name);
    assert.deepEqual(namespaceNames, [`lifepp-candidate-${region}`, `lifepp-load-${region}`]);
    for (const namespace of namespaceNames) {
      const policies = items.filter((item) => item.kind === "NetworkPolicy" && item.metadata.namespace === namespace);
      assert.equal(policies.length, 1);
      assert.deepEqual(policies[0].spec, { podSelector: {}, policyTypes: ["Ingress", "Egress"] });
      const quota = items.find((item) => item.kind === "ResourceQuota" && item.metadata.namespace === namespace);
      assert.equal(quota.spec.hard["services.loadbalancers"], "0");
      assert.equal(quota.spec.hard["services.nodeports"], "0");
    }
    const deployment = items.find((item) => item.kind === "Deployment");
    assert.equal(deployment.spec.replicas, 0);
    assert.equal(deployment.spec.template.spec.automountServiceAccountToken, false);
    assert.equal(deployment.spec.template.spec.containers[0].image, fixtureImage);
    assert.ok(items.every((item) => !["Ingress", "NodePort", "LoadBalancer", "Secret"].includes(item.kind)));
    assert.ok(items.filter((item) => item.kind === "Service").every((item) => item.spec.type === "ClusterIP"));
  }
  assert.equal(planRoots.size, regions.size);
});

test("region selection rejects traversal and mutable image references", () => {
  assert.throws(() => run("../us-west"), /Usage:/);
  assert.throws(() => run("us-west", "registry.invalid/lifepp/runtime:latest"), /must include.*sha256 digest/);
});
