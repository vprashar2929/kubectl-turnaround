#!/usr/bin/env bash
# Inject two narrowly scoped fixtures in our own disposable cluster only.
set -euo pipefail
umask 077
export KUBECONFIG="$PWD/.lab/admin"
test -s "$KUBECONFIG"
kubectl get node lima-m1km-worker2 >/dev/null
kubectl create -f - <<YAML
apiVersion: policy/v1
kind: PodDisruptionBudget
metadata: {name: m1km-dns, namespace: kube-system}
spec:
  minAvailable: 1
  selector: {matchLabels: {k8s-app: kube-dns}}
YAML
cleanup_pdb(){ kubectl delete pdb -n kube-system m1km-dns; }
trap cleanup_pdb EXIT
# This webhook matches only ordinary updates to one lab Node. The test
# makes no such updates. Its backend would disappear on scale-down.
kubectl create -f - <<YAML
apiVersion: admissionregistration.k8s.io/v1
kind: ValidatingWebhookConfiguration
metadata: {name: m1km-dependency}
webhooks:
- name: node.orders.m1km.example
  clientConfig:
    service: {namespace: orders, name: orders, port: 80}
  rules:
  - operations: [UPDATE]
    apiGroups: [""]
    apiVersions: [v1]
    resources: [nodes]
  objectSelector:
    matchLabels: {kubernetes.io/hostname: lima-m1km-worker2}
  admissionReviewVersions: ["v1"]
  sideEffects: None
  failurePolicy: Fail
  timeoutSeconds: 1
YAML
cleanup(){ kubectl delete validatingwebhookconfiguration m1km-dependency; cleanup_pdb; }
trap cleanup EXIT
kubectl wait -n kube-system --for=jsonpath='{.status.desiredHealthy}'=1 pdb/m1km-dns --timeout=30s
code=0
bash test/lab/plan.sh --json >.lab/blocked.json || code=$?
test "$code" = 2
jq -e '.Phase=="Blocked" and .Report.Digest=="" and
  any(.Report.Blockers[]; .Resource=="kube-system/PDB/m1km-dns" and (.Reason|contains("final eviction"))) and
  any(.Report.Blockers[]; .Resource=="webhook/node.orders.m1km.example")' .lab/blocked.json
cleanup
trap - EXIT
bash test/lab/plan.sh --json >.lab/clear.json
jq -e '.Phase=="Planned" and (.Report.Digest|length)>0 and (.Report.Plan.Nodes|length)==5' .lab/clear.json
jq -r '.ID, .Phase, .Report.Digest' .lab/clear.json
