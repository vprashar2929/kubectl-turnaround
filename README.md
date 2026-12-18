# Turnaround

Turnaround is a `kubectl` plugin for rehearsing a planned shutdown of an entire Kubernetes cluster. It checks what will go offline, saves the plan outside the cluster and records each change so another operator can inspect the run even when the API is unreachable.

> **Experimental · Disposable kubeadm labs only.** Preparing a run takes applications and cluster DNS offline. Keep every host running, even at `ReadyForShutdown`. The current version can cancel a rehearsal. It cannot power off hosts or verify recovery after an outage.

## Build from source

From the repository root on macOS or Linux, use Go 1.26.1 or newer, Make and kubectl.

```sh
make build
export PATH="$PWD/bin:$PATH"
kubectl turnaround --help
kubectl turnaround plan --help
```

These commands work without a cluster. You can also run `bin/kubectl-turnaround` directly.

## How a rehearsal works

| Command | Effect |
| --- | --- |
| `kubectl turnaround plan` | Inspect Kubernetes, the hosts, etcd and backup evidence. Save the expected downtime and any blockers locally. A blocked plan has no approval digest. |
| `kubectl turnaround prepare` | Recheck the approved plan, export and check an etcd snapshot, suspend schedules, scale down approved writers, cordon nodes and drain eligible Pods. This interrupts service. |
| `kubectl turnaround status --offline` | List active runs. Add `--run ID` for the last checkpoint and pending operation. No credentials or cluster connection are needed. |
| `kubectl turnaround abort` | Reverse changes owned by this run, preserve prior cordons and replica counts, and check workload health and storage before resuming schedules. |

After an interruption, set `JOURNAL` to the original journal path and `RUN_ID` to the ID printed by `plan`. Check the observation time before relying on a saved result. Live health requires a fresh inspection.

```sh
kubectl turnaround status --offline --journal "$JOURNAL" --run "$RUN_ID"
```

All four commands support `--json`. Review application data and any missed Jobs before allowing schedules to resume. See the [operator guide](docs/operations.md) for required inputs, approvals, cancellation and exit codes.

## Supported lab

The tested layout has three kubeadm control planes with stacked etcd and two workers. It uses Ubuntu 24.04, containerd, CoreDNS, kube-proxy, Flannel and the NFS CSI driver. The application uses Deployments and CronJobs. Turnaround blocks unsupported workloads and unfamiliar cluster components.

- [Build a disposable lab](test/lab/README.md#rebuild-from-fresh-guests) on an Apple Silicon Mac with Lima, five Kubernetes VMs and a separate load balancer and storage VM.
- [Review the sample inventory](examples/inventory.yaml) and [access rules](test/lab/access.yaml) before planning.
- [Rehearse and cancel](test/lab/README.md#rehearse-and-cancel) and check what the [validation runs established](test/lab/README.md#validation-results).

The project goal is safe, planned, whole-cluster shutdown and verified recovery. Testing so far covers preparation and cancellation with the machines running.

## Contributing

Run `make check` without a cluster. See [contributing](CONTRIBUTING.md) for the development workflow and [security](SECURITY.md) for private reporting.

Licensed under the [Apache License 2.0](LICENSE).
