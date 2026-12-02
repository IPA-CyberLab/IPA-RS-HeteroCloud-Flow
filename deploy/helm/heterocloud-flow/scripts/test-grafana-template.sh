#!/usr/bin/env bash
set -euo pipefail

chart_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
repo_dir=$(cd "$chart_dir/../../.." && pwd)
environment_values="$repo_dir/deploy/helm/heterocloud-flow/ci/scheduling-values.yaml"
work_dir=$(mktemp -d)
trap 'rm -rf "$work_dir"' EXIT

helm template heterocloud-flow "$chart_dir" \
  --namespace heterocloud-flow \
  --values "$environment_values" \
  --show-only templates/grafana.yaml > "$work_dir/grafana.yaml"

grep -q '^  replicas: 3$' "$work_dir/grafana.yaml"
grep -q 'hostNetwork: true' "$work_dir/grafana.yaml"
grep -q 'targetPort: 13000' "$work_dir/grafana.yaml"
grep -A1 -F 'name: GF_DATABASE_MAX_OPEN_CONN' "$work_dir/grafana.yaml" | grep -Fq 'value: "5"'
grep -A1 -F 'name: GF_DATABASE_MAX_IDLE_CONN' "$work_dir/grafana.yaml" | grep -Fq 'value: "2"'
if grep -q 'containerPort: 13000' "$work_dir/grafana.yaml"; then
  echo "host-network Grafana rendered a redundant CRI host-port reservation" >&2
  exit 1
fi
grep -q 'grafana/grafana:13.1.0@sha256:121a7a9ece6dc10b969f1f96eed64b4f07dfac0d0b8abc070f7cb83bbde86f63' "$work_dir/grafana.yaml"
grep -q 'kind: PodDisruptionBudget' "$work_dir/grafana.yaml"
grep -q '^  minAvailable: 1$' "$work_dir/grafana.yaml"
grep -q 'loadBalancerClass: "heteronetwork.io/public"' "$work_dir/grafana.yaml"
grep -q 'networking.heteronetwork.io/traffic-mode: "forwarded"' "$work_dir/grafana.yaml"
grep -q 'networking.heteronetwork.io/ingress-replicas: "3"' "$work_dir/grafana.yaml"
grep -q '198.51.100.0/24' "$work_dir/grafana.yaml"
grep -q 'name: heterocloud-flow-grafana' "$work_dir/grafana.yaml"
grep -q 'key: database-url' "$work_dir/grafana.yaml"
grep -q 'key: secret-key' "$work_dir/grafana.yaml"
grep -q 'name: GF_DATABASE_LOCKING_ATTEMPT_TIMEOUT_SEC' "$work_dir/grafana.yaml"
grep -q 'value: "300"' "$work_dir/grafana.yaml"
grep -q 'name: GF_PLUGINS_PREINSTALL_DISABLED' "$work_dir/grafana.yaml"
grep -q 'path: /etc/grafana/dashboards' "$work_dir/grafana.yaml"

# A responsive health endpoint does not guarantee the actual UI is responsive.
awk '/^          readinessProbe:/{p=1} /^          livenessProbe:/{p=0} p' "$work_dir/grafana.yaml" > "$work_dir/readiness.yaml"
grep -q 'path: /login' "$work_dir/readiness.yaml"
grep -q 'timeoutSeconds: 1' "$work_dir/readiness.yaml"
grep -q 'failureThreshold: 3' "$work_dir/readiness.yaml"
grep -q 'successThreshold: 2' "$work_dir/readiness.yaml"
awk '/^          livenessProbe:/{p=1} /^          resources:/{p=0} p' "$work_dir/grafana.yaml" > "$work_dir/liveness.yaml"
test "$(grep -c 'path: /api/health' "$work_dir/liveness.yaml")" -eq 2

awk '
  /^  heterocloud-flow.json: \|$/ { emit = 1; next }
  emit && /^---$/ { emit = 0 }
  emit { sub(/^    /, ""); print }
' "$work_dir/grafana.yaml" > "$work_dir/dashboard.json"

jq -e '
  .uid == "heterocloud-flow-overview" and
  .title == "HeteroCloud Flow and VPN" and
  (.panels | length) == 13 and
  ([.panels[].title] | index("HeteroNetwork VPN bandwidth") != null) and
  ([.panels[].title] | index("TURN throughput") != null) and
  ([.panels[].title] | index("Node CPU utilization") != null) and
  ([.panels[].title] | index("Node metrics availability") != null) and
  ([.panels[].title] | index("Monitoring target availability") == null)
' "$work_dir/dashboard.json" >/dev/null

jq -e '
  .templating.list[0].definition == "query_result(up{job=\"heteronetwork-agents\"})" and
  .templating.list[0].query.query == "query_result(up{job=\"heteronetwork-agents\"})" and
  .templating.list[0].regex == "/node=\"([^\"]+)\"/" and
  ([.panels[].targets[]?.expr | select(contains("node=~\"$node\""))]
    | all(contains("up{job=\"heteronetwork-agents\"} @ end()")))
' "$work_dir/dashboard.json" >/dev/null

grep -q 'heteronetwork:node_vpn_receive_bytes_per_second' "$work_dir/dashboard.json"
grep -q 'flow:node_cpu_utilization:ratio' "$work_dir/dashboard.json"
grep -q 'max by (node) (flow:node_cpu_utilization:ratio' "$work_dir/dashboard.json"
grep -q 'max by (node) (flow:node_memory_working_set:ratio' "$work_dir/dashboard.json"
grep -q 'turn_total_traffic_rcvb' "$work_dir/dashboard.json"

helm template heterocloud-flow "$chart_dir" \
  --namespace heterocloud-flow \
  --values "$environment_values" \
  --show-only templates/networkpolicy.yaml > "$work_dir/networkpolicy.yaml"
grep -q 'name: heterocloud-flow-grafana' "$work_dir/networkpolicy.yaml"
grep -q 'port: 13000' "$work_dir/networkpolicy.yaml"
grep -q 'cidr: "10.200.0.0/24"' "$work_dir/networkpolicy.yaml"

if helm template heterocloud-flow "$chart_dir" \
  --namespace heterocloud-flow \
  --values "$environment_values" \
  --set monitoring.grafana.replicaCount=1 \
  --set monitoring.grafana.podDisruptionBudget.minAvailable=2 \
  --show-only templates/grafana.yaml > /dev/null 2>&1; then
  echo "Grafana template accepted a PDB minAvailable greater than replicaCount" >&2
  exit 1
fi
