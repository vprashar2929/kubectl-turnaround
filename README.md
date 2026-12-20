# Turnaround

Turnaround is a `kubectl` plugin that orchestrates safe, planned, whole-cluster shutdowns and verified recovery for Kubernetes clusters. It checks what will go offline, saves the plan outside the cluster and records each change so another operator can inspect the run even when the API is unreachable.

> **Experimental.** Currently validated on kubeadm-based lab clusters only. Production use is not yet recommended.
>
> Preparing a run takes applications and cluster DNS offline. The separate `shutdown` command powers off real machines. Keep the management host, load balancer, storage and VM console available throughout the outage.

## Build from source

From the repository root on macOS or Linux, use Go 1.26.1 or newer, Make and kubectl.

```sh
make build
export PATH="$PWD/bin:$PATH"
kubectl turnaround --help
kubectl turnaround plan --help
```

These commands work without a cluster. You can also run `bin/kubectl-turnaround` directly.

## Inspect a cluster

From a laptop or management VM with a trusted kubeconfig, run the following against your current context.

```sh
kubectl turnaround plan
```

Use `--context NAME` for one invocation or `--kubeconfig FILE` to select one file. Check the displayed context, API endpoint and `kube-system` UID. This first inspection shows nodes, workloads and storage without SSH or changes to the cluster. It saves a **Blocked** run locally and exits **2**. Review the missing checks and [supply the remaining inputs](docs/operations.md#plan-inputs) to get a plan you can approve.

## How a maintenance window works

| Command | Effect |
| --- | --- |
| `kubectl turnaround plan` | Inspect Kubernetes. With the full inputs, also check hosts, etcd, execution permissions and backup evidence. A blocked plan has no approval digest. |
| `kubectl turnaround prepare` | Recheck the approved plan, export and check an etcd snapshot, suspend schedules, scale down approved writers, cordon nodes and drain eligible Pods. This interrupts service. |
| `kubectl turnaround status --offline` | List active runs. Add `--run ID` for the last checkpoint and pending operation. No credentials or cluster connection are needed. |
| `kubectl turnaround abort` | Before the first power request, reverse changes owned by this run, preserve prior cordons and replica counts, and check workload health and storage before resuming schedules. |
| `kubectl turnaround shutdown` | Request one orderly host shutdown at a time, workers first. Independently confirm each VM off before advancing. |
| `kubectl turnaround recover` | Start from the saved journal. Follow the manual power-on prompts and restore owned changes after the original cluster returns. |
| `kubectl turnaround verify` | Use fresh read-only observations to check identity, readiness, scheduling, storage and workloads. A recovered partial outage stays distinct. |

After an interruption, set `JOURNAL` to the original journal path and `RUN_ID` to the ID printed by `plan`. Check the observation time before relying on a saved result. Live health requires a fresh inspection.

```sh
kubectl turnaround status --offline --journal "$JOURNAL" --run "$RUN_ID"
```

All seven commands support `--json`. Review application data and any missed Jobs before allowing schedules to resume. See the [operator guide](docs/operations.md) for required inputs, approvals, cancellation and exit codes.

## Supported lab

The tested layout has three kubeadm control planes with stacked etcd and two workers. It uses Ubuntu 24.04, containerd, CoreDNS, kube-proxy, Flannel and the NFS CSI driver. The application uses Deployments and CronJobs. Turnaround blocks unsupported workloads and unfamiliar cluster components.

- [Build a disposable lab](test/lab/README.md#rebuild-from-fresh-guests) on an Apple Silicon Mac with Lima, five Kubernetes VMs and a separate load balancer and storage VM.
- [Review the sample inventory](examples/inventory.yaml) and [access rules](test/lab/access.yaml) before planning.
- [Rehearse and cancel](test/lab/README.md#rehearse-and-cancel) or [shut down and recover](test/lab/README.md#shut-down-and-recover). Read the [validation results and limitations](test/lab/README.md#validation-results).

## Contributing

Run `make check` without a cluster. See [contributing](CONTRIBUTING.md) for the development workflow and [security](SECURITY.md) for private reporting.

Licensed under the [Apache License 2.0](LICENSE).
