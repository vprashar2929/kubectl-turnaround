#!/usr/bin/env bash
# Install a policy webhook that must approve every new Pod, including its own.
# It works until its Pod is evicted. Then the lab cannot start any new Pods.
set -euo pipefail
umask 077
export KUBECONFIG="$PWD/.lab/admin"
test -s "$KUBECONFIG"
kubectl get node lima-m1km-cp1 >/dev/null
certs=$(mktemp -d)
trap 'rm -f "$certs"/tls.{crt,key}; rmdir "$certs"' EXIT
openssl req -x509 -newkey rsa:2048 -nodes -days 30 -subj /CN=gate.gate.svc \
  -addext subjectAltName=DNS:gate.gate.svc -keyout "$certs/tls.key" -out "$certs/tls.crt" 2>/dev/null
kubectl create namespace gate
kubectl -n gate create secret tls gate --cert="$certs/tls.crt" --key="$certs/tls.key"
kubectl apply -f - <<'YAML'
apiVersion: v1
kind: Service
metadata: {name: gate, namespace: gate}
spec:
  selector: {app: gate}
  ports: [{port: 443, targetPort: 8443}]
---
apiVersion: apps/v1
kind: Deployment
metadata: {name: gate, namespace: gate}
spec:
  selector: {matchLabels: {app: gate}}
  template:
    metadata: {labels: {app: gate}}
    spec:
      containers:
      - name: gate
        image: registry.k8s.io/e2e-test-images/agnhost:2.53
        args: [webhook, --port=8443, --tls-cert-file=/certs/tls.crt, --tls-private-key-file=/certs/tls.key]
        readinessProbe: {tcpSocket: {port: 8443}}
        volumeMounts: [{name: certs, mountPath: /certs}]
      volumes:
      - name: certs
        secret: {secretName: gate}
YAML
kubectl -n gate rollout status deployment/gate --timeout=120s
kubectl create -f - <<YAML
apiVersion: admissionregistration.k8s.io/v1
kind: ValidatingWebhookConfiguration
metadata: {name: gate}
webhooks:
- name: gate.turnaround.example
  clientConfig:
    service: {namespace: gate, name: gate, path: /pods}
    caBundle: $(base64 <"$certs/tls.crt" | tr -d '\n')
  rules:
  - {operations: [CREATE], apiGroups: [""], apiVersions: [v1], resources: [pods]}
  admissionReviewVersions: [v1]
  sideEffects: None
  failurePolicy: Fail
  timeoutSeconds: 3
YAML
# Ready Pods are not enough. Wait until the API server can reach the webhook.
for _ in {1..30}; do
  if kubectl -n gate run probe --image=busybox:1.36 --restart=Never --dry-run=server -- true >/dev/null 2>&1; then exit 0; fi
  sleep 1
done
echo 'The webhook does not answer' >&2
exit 1
