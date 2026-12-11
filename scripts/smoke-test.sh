#!/usr/bin/env bash
# Smoke & conformance check against a live pertisk-k8s-rusts dual-stack cluster.
set -euo pipefail

KUBECONFIG="${KUBECONFIG:-$HOME/.kube/pertisk-k8s-rusts.conf}"
export KUBECONFIG

echo "== 1. Cluster nodes & dual-stack IPs =="
kubectl get nodes -o wide
NODE_IPV6_COUNT=$(kubectl get nodes -o json | jq '[.items[].status.addresses[] | select(.type=="InternalIP" and (.address | contains(":")))] | length')
echo "Nodes with IPv6 InternalIP: $NODE_IPV6_COUNT"
test "$NODE_IPV6_COUNT" -ge 1

echo "== 2. Dual-stack podCIDRs =="
POD_CIDR_COUNT=$(kubectl get nodes -o json | jq '[.items[].spec.podCIDRs | select(length == 2)] | length')
echo "Nodes with dual-stack podCIDRs: $POD_CIDR_COUNT"
test "$POD_CIDR_COUNT" -ge 1

echo "== 3. Dual-stack Services =="
SVC_DS_COUNT=$(kubectl get svc -A -o json | jq '[.items[] | select((.spec.clusterIPs | length) == 2)] | length')
echo "Dual-stack Services: $SVC_DS_COUNT"
test "$SVC_DS_COUNT" -ge 1

echo "== 4. Dual-stack Pods =="
POD_DS_COUNT=$(kubectl get pods -A -o json | jq '[.items[] | select((.status.podIPs | length) == 2)] | length')
echo "Dual-stack Pods: $POD_DS_COUNT"
test "$POD_DS_COUNT" -ge 1

echo "== 5. Control-plane & core namespaces =="
kubectl get ns
kubectl get pods -n kube-system

echo "smoke-test ok"
