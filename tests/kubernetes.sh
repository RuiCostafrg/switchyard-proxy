#!/usr/bin/env bash
# Deploys deploy/kubernetes.yaml, with the image it pins, to a throwaway kind cluster.
set -euo pipefail
# Unique, so cleanup can never delete a cluster this run did not create.
cluster=switchyard-test-$$-$RANDOM
dir=$(mktemp -d)
export KUBECONFIG=$dir/kubeconfig
cleanup() {
  code=$?
  if ((code)); then
    kubectl get pods -o wide || true
    kubectl describe pods -l app=switchyard || true
    kubectl logs -l app=switchyard --tail=50 || true
  fi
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
# Without a probe, Kubernetes would count every running pod as ready.
kubectl get deployment switchyard -o json |
  jq -e '.spec.template.spec.containers[0]
    | .readinessProbe.httpGet.path == "/readyz" and .readinessProbe.httpGet.port == "health"
      and .livenessProbe.httpGet.path == "/livez" and .livenessProbe.httpGet.port == "health"'
# Completes only when /readyz answers on every replica.
for name in legacy replacement switchyard; do
  kubectl rollout status "deployment/$name" --timeout=180s
done

# Call from inside the cluster, so that the request goes through DNS and the Service.
kubectl run client --image=curlimages/curl:8.11.1 --restart=Never -- \
    --retry 5 --retry-connrefused --fail --silent --show-error http://switchyard/catalog
kubectl wait pod/client --for=jsonpath='{.status.phase}'=Succeeded --timeout=90s
test "$(kubectl logs client)" = '{"price":1}'
for _ in {1..20}; do
  kubectl logs -l app=switchyard --tail=-1 > "$dir/proxy.log"
  if grep -q '"event":"response_mismatch"' "$dir/proxy.log"; then break; fi
  sleep 1
done
grep '"event":"response_mismatch"' "$dir/proxy.log" |
  jq -e '.hop == "kind-test" and .primary == "A" and .paths == ["/price"]'

# A failing /livez restarts a pod after three probes, 10 seconds apart.
sleep 45
kubectl get pods -l app=switchyard -o json |
  jq -e '[.items[].status.containerStatuses[].restartCount] | add == 0'

kubectl rollout restart deployment/switchyard
kubectl rollout status deployment/switchyard --timeout=180s
