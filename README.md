# Turnaround

Turnaround is a `kubectl` plugin for planned, whole-cluster shutdowns. It answers two questions.

- **Will my cluster come back?** `plan` warns about things that can stop a restart and saves the current state to a file.
- **Did it?** `verify` compares the cluster with that file and separates what the outage broke from what was already broken.

**This release only reads the cluster.** It refuses to send anything except GET requests. You cordon, drain, power off and power on yourself. It needs a kubeconfig and nothing installed in the cluster.

> **Experimental.** Tested through a full shutdown of one kubeadm lab cluster. On K3s, only `plan` and `verify` have been tried, without a shutdown.

## Install

You need Go 1.26.1 or newer, Make and kubectl.

```sh
make build
export PATH="$PWD/bin:$PATH"
kubectl turnaround --help
```

## Use it

**1. Before the shutdown, while everything still runs**, save the state. Copy the file somewhere that stays on during the outage.

```sh
kubectl turnaround plan -o before.json
```

```text
Could stop the restart or lose data
  ValidatingWebhook gate/gate.turnaround.example
    While gate/gate is down, it blocks its own replacement Pods and new system Pods in kube-flannel, kube-system. ...
    -> Change its rules or selectors to skip them, or plan to set its failurePolicy to Ignore during recovery and back to Fail afterwards.
```

**2. Shut down and restart** using your own runbook.

**3. After the restart**, compare. Whoever does the recovery needs only the file and a kubeconfig for the cluster.

```sh
kubectl turnaround verify -f before.json
```

```text
Nodes restarted since then: 5 of 5

Changed
  CronJob orders/nightly: was "active", now "suspended"

Same as before: 27
```

Run it again as you fix things. It exits 0 when nothing is worse or changed, 2 when something is or could not be compared, and 1 on errors. A file saved before an unplanned outage works the same way.

## What it checks

| `plan` warns about | Why |
| --- | --- |
| Admission webhooks that fail closed and depend on Pods in the cluster | New Pods can be blocked, including the webhook's own |
| StatefulSets that delete their volume claims when scaled down | Stopping them can delete data |
| Disruption budgets | Draining every node hangs |
| Pods without a controller | A drain deletes them for good |
| Running Jobs and active CronJobs | They get interrupted, or start before you have checked your data |
| An API certificate that expires within 30 days | The cluster may not come back after it expires |

`verify` compares nodes, cordons, workload readiness and replica counts, static and operator-managed Pods, CronJobs, volume claims and webhooks. Just after a cold start the API can repeat old states. So a node needs a recent heartbeat, Pods on a rebooted node must have started after the file was saved, and a clean result has to hold for 15 seconds. This makes a wrong all clear unlikely, not impossible, so check your applications too.

**It cannot check** application data, backups, etcd, DNS, load balancers, storage servers or GitOps tools. It does not compare Jobs or other Pods with the restart policy `Never` or `OnFailure`, which includes KubeVirt virtual machines. Anything your account may not list is reported as not checked. The file contains the names of your workloads, nodes and volumes, but no Secrets, Pod specs or credentials.

## What comes next

Cordoning, draining and guided recovery may follow if people find these checks useful. An earlier lab version that also changed the cluster and powered off machines is in the history at commit `9770b9a`.

**Have you had to shut down a whole cluster?** Please [open an issue](https://github.com/vprashar2929/kubectl-turnaround/issues) about what went wrong, or what `plan` missed.

See [contributing](CONTRIBUTING.md), [security](SECURITY.md) and the [lab guide](test/lab/README.md). Licensed under the [Apache License 2.0](LICENSE).
