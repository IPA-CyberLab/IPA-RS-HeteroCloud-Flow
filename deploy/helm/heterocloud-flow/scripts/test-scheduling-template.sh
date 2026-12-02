#!/usr/bin/env bash
set -euo pipefail

chart_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
repo_dir=$(cd "$chart_dir/../../.." && pwd)
environment_values="$repo_dir/deploy/helm/heterocloud-flow/ci/scheduling-values.yaml"
tmp_dir=$(mktemp -d)
trap 'rm -rf "$tmp_dir"' EXIT

for component in api matchmaker signaling livekit coturn prometheus grafana pdb database-proxy; do
  helm template flow "$chart_dir" -f "$environment_values" \
    --namespace heterocloud-flow \
    --show-only "templates/${component}.yaml" >"$tmp_dir/${component}.yaml"
done

for component in api matchmaker signaling livekit; do
  grep -q '^  replicas: 4$' "$tmp_dir/${component}.yaml"
  grep -q '^          nodeTaintsPolicy: Honor$' "$tmp_dir/${component}.yaml"
done

# Small two-worker clusters may reduce these components to two replicas, while
# a single replica must remain rejected by the chart's availability contract.
for component in api matchmaker signaling livekit; do
  helm template flow "$chart_dir" -f "$environment_values" \
    --namespace heterocloud-flow --set "${component}.replicaCount=2" \
    --show-only "templates/${component}.yaml" >"$tmp_dir/${component}-two.yaml"
  grep -q '^  replicas: 2$' "$tmp_dir/${component}-two.yaml"
  if helm template flow "$chart_dir" -f "$environment_values" \
      --namespace heterocloud-flow --set "${component}.replicaCount=1" \
      >"$tmp_dir/${component}-one.yaml" 2>/dev/null; then
    echo "$component unexpectedly accepted one replica" >&2
    exit 1
  fi
done

for component in prometheus grafana; do
  grep -q '^  replicas: 3$' "$tmp_dir/${component}.yaml"
  grep -q '^  minAvailable: 1$' "$tmp_dir/${component}.yaml"
  grep -A1 '^        podAntiAffinity:$' "$tmp_dir/${component}.yaml" |
    grep -q '^          requiredDuringSchedulingIgnoredDuringExecution:$'
  sed -n '/^        nodeAffinity:$/,/^[^ ]/p' "$tmp_dir/${component}.yaml" >"$tmp_dir/${component}-nodes.yaml"
  grep -q '^          requiredDuringSchedulingIgnoredDuringExecution:$' "$tmp_dir/${component}-nodes.yaml"
  grep -q '^                  - key: kubernetes.io/hostname$' "$tmp_dir/${component}-nodes.yaml"
  grep -q '^                    operator: In$' "$tmp_dir/${component}-nodes.yaml"
  test "$(grep -c '^                      - ' "$tmp_dir/${component}-nodes.yaml")" -eq 3
  for node in fixture-node-1 fixture-node-2 fixture-node-3; do
    grep -q "^                      - ${node}$" "$tmp_dir/${component}-nodes.yaml"
  done
done

for component in api matchmaker signaling; do
  ! grep -q '^      nodeSelector:$' "$tmp_dir/${component}.yaml"
  grep -q '^          requiredDuringSchedulingIgnoredDuringExecution:$' "$tmp_dir/${component}.yaml"
  for node in fixture-node-1 fixture-node-2 fixture-node-3 fixture-node-4; do
    grep -q -- "- \"$node\"" "$tmp_dir/${component}.yaml"
  done
  ! grep -q -- '- "example-peer-b"' "$tmp_dir/${component}.yaml"
  ! grep -q -- '- "excluded-fixture-host"' "$tmp_dir/${component}.yaml"
done

for component in livekit prometheus grafana; do
  ! grep -q '^      nodeSelector:' "$tmp_dir/${component}.yaml"
done

test "$(grep -c '^  replicas: 2$' "$tmp_dir/coturn.yaml")" -eq 2
test "$(grep -c '^          nodeTaintsPolicy: Honor$' "$tmp_dir/coturn.yaml")" -eq 2
test "$(grep -c 'networking.heteronetwork.io/direct-placement-class: turn' "$tmp_dir/coturn.yaml")" -eq 2
! grep -q '^      nodeSelector:$' "$tmp_dir/coturn.yaml"
for node in fixture-node-2 fixture-node-4; do
  test "$(grep -c -- "- \"$node\"" "$tmp_dir/coturn.yaml")" -eq 2
done
for node in fixture-node-1 fixture-node-3; do
  ! grep -q -- "- \"$node\"" "$tmp_dir/coturn.yaml"
done


helm template flow "$chart_dir" -f "$environment_values" \
  --namespace heterocloud-flow >"$tmp_dir/all.yaml"
test "$(grep -c '^  replicas: 4$' "$tmp_dir/all.yaml")" -eq 4
test "$(grep -c '^  replicas: 3$' "$tmp_dir/all.yaml")" -eq 3
grep -Eq 'sentinel monitor flowmaster .* 6379 3' "$tmp_dir/all.yaml"
grep -Fq 'sentinel down-after-milliseconds flowmaster 2000' "$tmp_dir/all.yaml"
grep -Fq 'sentinel failover-timeout flowmaster 10000' "$tmp_dir/all.yaml"
grep -Fq 'sentinel parallel-syncs flowmaster 2' "$tmp_dir/all.yaml"
for index in 0 1 2; do
  grep -Fq "heterocloud-flow-redis-node-${index}.heterocloud-flow-redis-headless.heterocloud-flow.svc.cluster.local:26379" "$tmp_dir/all.yaml"
done
grep -q '^  internalTrafficPolicy: Local$' "$tmp_dir/all.yaml"
grep -q 'nodeName: "fixture-node-2"' "$tmp_dir/all.yaml"
grep -q 'nodeName: "fixture-node-2"' "$tmp_dir/database-proxy.yaml"
grep -q '^          preferredDuringSchedulingIgnoredDuringExecution:$' "$tmp_dir/livekit.yaml"
! grep -q '^          requiredDuringSchedulingIgnoredDuringExecution:$' "$tmp_dir/livekit.yaml"

helm template flow "$chart_dir" \
  --namespace heterocloud-flow \
  --set-string 'database.nodeSelector.database\.example\.com/proxy-ready=true' \
  --show-only templates/migration-job.yaml >"$tmp_dir/migration.yaml"
grep -q '^      nodeSelector:$' "$tmp_dir/migration.yaml"
grep -q 'database.example.com/proxy-ready: "true"' "$tmp_dir/migration.yaml"

printf 'Flow scheduling and monitoring isolation tests passed\n'
