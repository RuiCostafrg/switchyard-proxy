#!/usr/bin/env bash
# Deploys deploy/kubernetes.yaml, with the image it pins, to a throwaway kind cluster.
set -euo pipefail
cluster=switchyard-test
dir=$(mktemp -d)
export KUBECONFIG=$dir/kubeconfig
forward=""
cleanup() {
  code=$?
  if ((code)); then
    kubectl get pods -o wide || true
    kubectl describe pods -l app=switchyard || true
    kubectl logs -l app=switchyard --tail=50 || true
  fi
  if [[ -n "$forward" ]]; then kill "$forward" || true; fi
  kind delete cluster --name "$cluster" || true
  rm -rf "$dir"
  exit "$code"
}
trap cleanup EXIT
kind create cluster --name "$cluster" --wait 120s

# The two services the example points to. They disagree on the price.
service() {
  kubectl create deployment "$1" --image=hashicorp/http-echo:1.0.0 --port=8080 \
      -- /http-echo -listen=:8080 "-text=$2"
  kubectl expose deployment "$1" --port=8080
}
service legacy '{"price":1}'
service replacement '{"price":2}'
kubectl apply -f deploy/kubernetes.yaml
kubectl set env deployment/switchyard PROXY_NAME=kind-test \
    ROUTES='[{"path":"/catalog","policy":{"shadow":true,"compare":{}}}]'
# Completes only when /readyz answers on every replica.
for name in legacy replacement switchyard; do
  kubectl rollout status "deployment/$name" --timeout=180s
done

kubectl port-forward service/switchyard 19090:80 > "$dir/forward.log" &
forward=$!
body=$(curl --retry 10 --retry-delay 1 --retry-connrefused --fail --silent --show-error \
    http://127.0.0.1:19090/catalog)
test "$body" = '{"price":1}'
for _ in {1..20}; do
  kubectl logs -l app=switchyard --tail=-1 > "$dir/proxy.log"
  if grep -q '"event":"response_mismatch"' "$dir/proxy.log"; then break; fi
  sleep 1
done
grep '"event":"response_mismatch"' "$dir/proxy.log" |
  jq -e '.hop == "kind-test" and .primary == "A" and .paths == ["/price"]'

# A rollout must finish cleanly, and the probes must not have restarted any pod.
kubectl rollout restart deployment/switchyard
kubectl rollout status deployment/switchyard --timeout=180s
kubectl get pods -l app=switchyard -o json |
  jq -e '[.items[].status.containerStatuses[].restartCount] | add == 0'
