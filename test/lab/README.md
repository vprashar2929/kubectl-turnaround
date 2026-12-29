# Disposable kubeadm lab

Three control planes with stacked etcd, two workers, and a separate VM for storage and the load balancer. **The scripts create and modify VMs.** Run them from the project root, only against the dedicated `m1km-*` Lima guests. They use the private `.lab/admin` kubeconfig and never change your current context.

## Shutdown exercise

This shows the problem Turnaround looks for. It installs a webhook that must approve every new Pod, including its own, then switches the whole cluster off and on.

```sh
make build
export KUBECONFIG="$PWD/.lab/admin" PATH="$PWD/bin:$PATH"
bash test/lab/webhook.sh
kubectl turnaround plan -o .lab/before.json
```

Expect a warning about `ValidatingWebhook gate/gate.turnaround.example`. Prepare and switch off by hand.

```sh
kubectl -n orders patch cronjob nightly -p '{"spec":{"suspend":true}}'
kubectl -n orders scale deployment/web --replicas=0
kubectl drain lima-m1km-worker{1,2} --ignore-daemonsets --delete-emptydir-data
kubectl drain lima-m1km-cp{1,2,3} --ignore-daemonsets --delete-emptydir-data
for n in worker1 worker2 cp1 cp2 cp3; do limactl stop "m1km-$n"; done
```

Start the control planes, then the workers. Worker 1 was cordoned before the exercise, so leave it.

```sh
for n in cp1 cp2 cp3 worker1 worker2; do limactl start --tty=false "m1km-$n"; done
kubectl wait --for=condition=Ready node --all --timeout=120s
kubectl uncordon lima-m1km-cp{1,2,3} lima-m1km-worker2
kubectl turnaround verify -f .lab/before.json
```

Every node is Ready, but the webhook, CoreDNS and the workers' network Pods stay down. Expect `verify` to name the webhook and exit 2. Follow its advice.

```sh
policy() { kubectl patch validatingwebhookconfiguration gate --type=json \
  -p "[{\"op\":\"replace\",\"path\":\"/webhooks/0/failurePolicy\",\"value\":\"$1\"}]"; }
policy Ignore
kubectl -n gate rollout status deployment/gate
kubectl -n kube-system rollout status deployment/coredns
policy Fail
kubectl -n orders scale deployment/web --replicas=1
kubectl -n orders rollout status deployment/web
kubectl get --raw /api/v1/namespaces/orders/services/orders:80/proxy/order | cmp - .lab/order
kubectl -n orders patch cronjob nightly -p '{"spec":{"suspend":false}}'
kubectl turnaround verify -f .lab/before.json
```

Expect `verify` to exit 0. Retries can take a minute or two. Remove the webhook with `kubectl delete validatingwebhookconfiguration/gate namespace/gate`.

### Result on 29 December 2026

Two runs with Kubernetes 1.35.12, by the same operator on both sides of each outage. The first followed the steps above.

- `plan` gave the warning before the shutdown. Lima showed all five cluster VMs stopped.
- 75 seconds after every node was Ready and uncordoned, the webhook and CoreDNS had no Pods. Flannel, kube-proxy and the NFS driver were missing on both workers.
- `verify` named the webhook, the cordons, the stopped application, the paused schedule and, later, the weakened webhook policy.
- After the steps above, `verify` found no differences and the stored order was unchanged.

In the second run the webhook skipped `gate` and `kube-system`, but not `kube-flannel`.

- `plan` warned that it blocks new system Pods in `kube-flannel`.
- 45 seconds after the restart, Flannel was missing on both workers. The webhook's Pod was stuck there without a network, so neither could start.
- `verify` named the webhook. After its advice and restoring the application, it found no differences and the stored order was unchanged.

## Build the lab

You need an Apple Silicon Mac with Lima, kubectl, OpenSSL and 11 GiB of memory for the guests. Start with no existing `m1km-*` guests.

```sh
set -e
umask 077
bash test/lab/create.sh cp1 cp2 cp3 worker1 worker2 hub
for node in cp1 cp2 cp3 worker1 worker2 hub; do
  limactl shell "m1km-$node" -- sudo -n bash -s <test/lab/packages.sh
done
bash test/lab/network.sh
bash test/lab/routes.sh
bash test/lab/bootstrap.sh >.lab/bootstrap.log 2>&1
bash test/lab/fixture.sh
```

- The guests keep their addresses across restarts. If nodes cannot reach each other, check `lab-routes.service` and the guest clocks.
- Kubelet's graceful shutdown is on, with 25 seconds in total and 15 for critical Pods.
- Keep everything in `.lab` private. It holds the cluster's admin credentials.
