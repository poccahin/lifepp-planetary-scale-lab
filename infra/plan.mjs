import { readFile } from "node:fs/promises";
import { canonicalJson, domainHash } from "../src/canonical.mjs";

const providerRegions = new Map([
  ["us-west", "us-west-2"],
  ["london", "eu-west-2"],
  ["singapore", "ap-southeast-1"]
]);

const labels = { "app.kubernetes.io/name": "lifepp-region-candidate" };

function resource(apiVersion, kind, name, namespace, body = {}) {
  return {
    apiVersion, kind,
    metadata: {
      name,
      ...(namespace === undefined ? {} : { namespace }),
      annotations: { "lifepp.io/claim-label": "[A]" }
    },
    ...body
  };
}

function namespaceResources(namespace, cpuMilli, memoryMiB) {
  const namespaceObject = resource("v1", "Namespace", namespace);
  namespaceObject.metadata.labels = {
    "pod-security.kubernetes.io/enforce": "restricted",
    "pod-security.kubernetes.io/enforce-version": "v1.35"
  };
  return [
    namespaceObject,
    resource("v1", "ServiceAccount", "workload", namespace, {
      automountServiceAccountToken: false
    }),
    resource("v1", "ResourceQuota", "workload", namespace, {
      spec: { hard: { pods: "12", "requests.cpu": `${cpuMilli}m`, "limits.cpu": `${cpuMilli}m`,
        "requests.memory": `${memoryMiB}Mi`, "limits.memory": `${memoryMiB}Mi`,
        "requests.ephemeral-storage": "1Gi", "limits.ephemeral-storage": "4Gi",
        "services.loadbalancers": "0", "services.nodeports": "0" } }
    }),
    resource("networking.k8s.io/v1", "NetworkPolicy", "default-deny", namespace, {
      spec: { podSelector: {}, policyTypes: ["Ingress", "Egress"] }
    })
  ];
}

function renderManifests(profile, image) {
  const namespace = `lifepp-candidate-${profile.region}`;
  const loadNamespace = `lifepp-load-${profile.region}`;
  const service = "regional-runtime";
  const cpu = profile.application_cpu_millicores;
  const memory = profile.application_memory_mib;
  return {
    apiVersion: "v1",
    kind: "List",
    items: [
      ...namespaceResources(namespace, 4_000, 4_096),
      ...namespaceResources(loadNamespace, 2_000, 2_048),
      resource("v1", "Service", service, namespace, {
        spec: { type: "ClusterIP", selector: labels, ports: [{ name: "http", port: 8080 }] }
      }),
      resource("apps/v1", "Deployment", service, namespace, {
        spec: {
          replicas: 0,
          revisionHistoryLimit: 3,
          progressDeadlineSeconds: 300,
          strategy: { type: "RollingUpdate", rollingUpdate: { maxSurge: 1, maxUnavailable: 0 } },
          selector: { matchLabels: labels },
          template: {
            metadata: { labels },
            spec: {
              serviceAccountName: "workload",
              automountServiceAccountToken: false,
              enableServiceLinks: false,
              terminationGracePeriodSeconds: 60,
              securityContext: { runAsNonRoot: true, runAsUser: 10001, runAsGroup: 10001,
                seccompProfile: { type: "RuntimeDefault" } },
              topologySpreadConstraints: [
                { maxSkew: 1, minDomains: 3, topologyKey: "topology.kubernetes.io/zone", whenUnsatisfiable: "DoNotSchedule",
                  labelSelector: { matchLabels: labels } }
              ],
              volumes: [{ name: "tmp", emptyDir: { sizeLimit: "64Mi" } }],
              containers: [{
                name: "regional-runtime",
                image,
                imagePullPolicy: "IfNotPresent",
                ports: [{ name: "http", containerPort: 8080 }],
                env: [
                  { name: "LIFEPP_REGION", value: profile.region },
                  { name: "LIFEPP_EXECUTION_MODE", value: "candidate" },
                  { name: "PORT", value: "8080" }
                ],
                volumeMounts: [{ name: "tmp", mountPath: "/tmp" }],
                securityContext: { allowPrivilegeEscalation: false, readOnlyRootFilesystem: true,
                  capabilities: { drop: ["ALL"] } },
                resources: {
                  requests: { cpu: `${cpu}m`, memory: `${memory}Mi`, "ephemeral-storage": "64Mi" },
                  limits: { cpu: `${cpu}m`, memory: `${memory}Mi`, "ephemeral-storage": "256Mi" }
                },
                startupProbe: { httpGet: { path: "/livez", port: "http" }, periodSeconds: 2, failureThreshold: 30 },
                livenessProbe: { httpGet: { path: "/livez", port: "http" }, periodSeconds: 10 },
                readinessProbe: { httpGet: { path: "/readyz", port: "http" }, periodSeconds: 5 }
              }]
            }
          }
        }
      }),
      resource("policy/v1", "PodDisruptionBudget", service, namespace, {
        spec: { maxUnavailable: 1, selector: { matchLabels: labels } }
      })
    ]
  };
}

function estimateMonthlyCost(profile) {
  const rate = profile.planned_rate_usd;
  const components = {
    node_compute: profile.node_count * profile.monthly_hours * rate.node_hour,
    database_compute: profile.database_nodes * profile.monthly_hours * rate.database_node_hour,
    database_storage: profile.database_capacity_gib * profile.database_nodes * rate.database_storage_gib_month,
    network_egress: profile.monthly_egress_gib * rate.egress_gib,
    platform: rate.platform_month,
    backups_observability: rate.backup_observability_month
  };
  const subtotal = Object.values(components).reduce((sum, amount) => sum + amount, 0);
  return {
    claim_label: "[A]", currency: "USD", interval: "month", rate_basis: "PLANNING_ASSUMPTIONS",
    components: Object.fromEntries(Object.entries(components).map(([item, cost]) => [item, Number(cost.toFixed(2))])),
    subtotal: Number(subtotal.toFixed(2)), budget_with_30_percent_reserve: Number((subtotal * 1.3).toFixed(2))
  };
}

async function main() {
  const [region, image, output, ...extra] = process.argv.slice(2);
  if (!providerRegions.has(region) || extra.length > 0 || (output !== undefined && output !== "--manifest")) {
    throw new Error("Usage: node infra/plan.mjs <us-west|london|singapore> <registry/repository@sha256:digest> [--manifest]");
  }
  if (!/^[a-z0-9][a-z0-9.-]+(?::[0-9]+)?\/[a-z0-9]+(?:[._/-][a-z0-9]+)*@sha256:[a-f0-9]{64}$/.test(image ?? "")) {
    throw new Error("Image reference must include a registry, repository, and sha256 digest");
  }
  const profile = JSON.parse(await readFile(new URL(`./regions/${region}.json`, import.meta.url), "utf8"));
  if (profile.region !== region || profile.provider !== "aws" || profile.provider_region !== providerRegions.get(region)
    || profile.claim_label !== "[A]") {
    throw new Error("Region profile mismatch");
  }
  const { candidate_replicas: replicas, application_cpu_millicores: cpu, application_memory_mib: memory } = profile;
  if (![replicas, cpu, memory].every((value) => Number.isSafeInteger(value) && value > 0)
    || replicas < 3 || replicas + 1 > 12 || (replicas + 1) * cpu > 4_000 || (replicas + 1) * memory > 4_096) {
    throw new Error("Candidate replicas and rollout surge exceed the namespace budget or fault-domain floor");
  }
  const manifests = renderManifests(profile, image);
  const plan = {
    claim_label: "[A]", artifact_type: "LifePPRegionalInfrastructureCandidate", artifact_version: "1.0.0",
    profile,
    monthly_cost_usd: estimateMonthlyCost(profile),
    observed_resource_status: "UNVERIFIED",
    evaluated_online_capacity: null,
    deployment_approved: false,
    protocol_finality_proved: false,
    transaction_submission: false,
    funding_enabled: false,
    asset_execution_enabled: false,
    asset_recovery_executor: "DISARMED",
    manifests
  };
  process.stdout.write(canonicalJson(output === "--manifest" ? manifests : {
    ...plan, plan_root: domainHash("lifepp:infra:regional-candidate:v1", plan)
  }));
}

await main();
