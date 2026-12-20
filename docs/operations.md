# Operating a maintenance window

Run Turnaround from a laptop or a management VM that stays available when the cluster API and DNS are down. The cluster can run locally or remotely. Keep the journal on encrypted persistent storage. Every operator working on the same cluster must use the same journal. Its default path is `~/.kube-maintenance/runs.db`. Set `--journal` on every command if you choose a different path.

For the included Lima lab, use the [lab guide](../test/lab/README.md). The examples below explain how to supply your own inputs for a matching lab.

## First inspection

Run `kubectl turnaround plan` with a trusted kubeconfig. Turnaround reads the files in `KUBECONFIG` in order using client-go's merge rules, or `~/.kube/config` if unset. An explicit `--kubeconfig FILE` selects only that file. The default is its effective `current-context`. Use `--context NAME` to override it for one command. An invalid selection blocks the run. Turnaround leaves your kubeconfig unchanged.

Check the displayed context, API endpoint and `kube-system` namespace UID. The first inspection shows node roles, cordons, ready versus desired replicas, active Jobs, standalone Pods and volume claims. A suspended CronJob can still have active Jobs. Nodes whose SSH checks fail stay visible as `host unverified`.

With just Kubernetes access, expect **Blocked** and exit **2**. This inspection makes no SSH connections and exports no snapshot. Reopen the result with `kubectl turnaround status --offline --run ID`. Run `plan` again with the missing inputs to obtain a review digest.

Use a trusted HTTPS endpoint, a configured CA and static credentials such as a token or client certificate. Turnaround keeps the selected credentials for the duration of each command. If Kubernetes rejects them with HTTP 401, refresh them and retry the command. The pilot rejects exec plugins, auth providers, impersonation, explicit proxies and disabled TLS verification. Offline status and the first recovery prompt work without a kubeconfig.

## Plan inputs

For a disposable kubeadm cluster matching the [tested layout](../README.md#supported-lab), adapt the [inventory example](../examples/inventory.yaml) to your three control planes and two workers. Save your copy as `inventory.yaml` outside the repository. The CLI checks all namespaces and only scales or suspends the listed application workloads. Set `RESTART_BY` to the latest expected restart time in RFC 3339 format. Run the command from your private inputs directory.

```sh
kubectl turnaround plan -f inventory.yaml --evidence evidence.json \
  --identity /absolute/path/to/inspection-key --restart-by "$RESTART_BY" \
  --journal /absolute/path/to/runs.db
```

- **Target.** The inventory's `kubernetes.context` and `kubernetes.apiEndpoint` are optional constraints. A conflict blocks the run. The plan binds the endpoint, CA fingerprint and `kube-system` UID. Live operations recheck these values before writes. Repeat any file or context override on each live command.
- **Permissions.** The selected identity reads resources across namespaces and defaults to handling access reviews and approved changes. To separate duties, add `--kubeconfig reader.conf --execution-kubeconfig reviewer.conf` to planning and the commands that change Kubernetes. The second file's current context must match the inventory constraints and reach the same cluster. Planning uses [SelfSubjectAccessReview](https://kubernetes.io/docs/reference/access-authn-authz/authorization/) requests to check permissions to patch approved fields and submit Pod evictions. Denied or inconclusive reviews block approval. See the [lab roles](../test/lab/access.yaml).
- **Host access.** Pin Ed25519 SSH host keys against the direct management IPs. Install `turnaround-helper` with a dedicated SSH key restricted to `inspect-v1`. The [lab installer](../test/lab/helper.sh) shows its restricted sudo rule. Confirm console access independently. Place compatible `etcdctl` on the control planes and `etcdutl` in the management host's PATH. Use a separate forced `snapshot-v1` key on control planes. Anyone able to export the etcd database can read cluster secrets. Use the current helper on all five hosts. It verifies the NFS source and the kubeadm lab’s default kubelet CSI path for the exact Pod UID and PV. Upgrade between rehearsals and create a fresh plan. An older helper that cannot attest to the static Pod manifest set will block planning.
- **Evidence.** Supply an attestation for the reviewed cluster and one successful backup reference per bound claim. Replace the example values below with the actual UIDs, reference and completion time. The example assumes a claim named `data` in namespace `demo`. An opaque reference identifies a backup managed outside the CLI. Never include credentials, signed URLs or the backup data. The CLI checks identity, timestamp and age. It cannot prove that a backup will restore or independently establish every external dependency.

```json
{
  "ClusterUID": "uid-of-kube-system",
  "ConsoleChecked": true,
  "FixedMembership": true,
  "NoExternalReconcilers": true,
  "Backups": [
    {
      "Claim": "demo/data",
      "VolumeUID": "uid-of-the-bound-persistent-volume",
      "Reference": "demo-backup-42",
      "Finished": "2026-12-17T14:00:00Z"
    }
  ]
}
```

## Rehearse and cancel

Use the [step-by-step lab procedure](../test/lab/README.md#rehearse-and-cancel) for this repository. A rehearsal interrupts service. Only proceed after reviewing the complete plan, confirming the application backup and isolating external traffic, writers and reconcilers. The snapshot directory must be private on a different filesystem from the journal. The operator confirms encryption and custody. The CLI checks the mount separation and permissions.

- Supply the exact digest and each named downtime approval to `prepare`. It rechecks the live plan before the snapshot and again before starting changes. Snapshot transfer integrity and readability do not establish restorability.
- `ReadyForShutdown` is the end of the rehearsal. Keep hosts and storage running. Use `abort` to reverse owned changes. The original cordons, zero counts and paused schedules stay in place. Expect new Pod identities.
- Without `--resume-schedules`, abort pauses when an owned schedule needs a decision. Check the application data and review missed executions. Unsuspending a CronJob can start missed Jobs immediately. Repeat `abort` with `--resume-schedules` only after accepting that risk.
- After an interruption, inspect `status --offline --run "$RUN_ID"` with the same journal. Resolve the reported cause and retry the same command and run. During preparation you can also choose `abort`. Once abort starts, only continue abort. Never remove the `maintenance.kubernetes.local/run` annotation to bypass a conflict. The default per-invocation deadline is five minutes, adjustable with `--timeout`.

If a Job finishes during preparation and retains a Pod outside the approved plan, cancel and create a fresh plan to review its UID. If eviction delivery is uncertain, abort keeps the writer held while the request can still affect the original Pod. Inspect its identity, version and disruption status. Retry abort once Kubernetes resolves the operation. Never force-delete a Pod or remove a budget to advance the run.

## Shut down from a reviewed drain

The [lab procedure](../test/lab/README.md#shut-down-and-recover) shows the commands. Keep the management host, independent console, external storage and load balancer running. Restrict a third SSH key to `poweroff-v1`. Anyone with this private key and the host identities can halt the lab. Store it separately from the inspection and snapshot keys.

1. At `ReadyForShutdown`, review the exact names, addresses, order and cluster UID in `status --offline`. To cancel, run `abort` before requesting power-off.
2. Supply the reviewed kube-system UID with `--confirm-cluster`. A request with `--power-identity` targets one host. The CLI rechecks the snapshot, drains and live hosts up to and including the first control-plane request. After that it uses only the journal, direct pinned SSH and console confirmations.
3. Check the pending host in the independent console. Only after observing it off, record `--confirm-off NODE`. The CLI records the actor and time. Repeat for the next host. Keep confirmed machines off. Wait for `Offline` before maintenance.

The restart deadline and data backup age apply to every new power request, even after quorum is lost. If either expires, resolve any pending request through the console. Use `abort` before the first request or `recover` after a confirmed stop. Neither path requires a fresh approval window.

A queued [systemctl poweroff](https://man7.org/linux/man-pages/man1/systemctl.1.html) or a lost SSH session leaves the request pending. After interruption check the journal before issuing any command. Never infer power state from SSH or API availability. If the host remains on, investigate the original request from the console. Resolve it to an orderly stop on the approved machine and boot before confirming. Do not force a shutdown. To end a partial shutdown choose `recover`, adding `--confirm-off NODE` if a confirmed stop is still pending. Once recovery starts, all unsent shutdowns are cancelled.

## Recover and verify

Start `recover --run ID` with the original journal, even when Kubernetes is unreachable. Follow the saved next action. Check external dependencies and start all stopped control planes manually before checking the API. The CLI requires the original machines, changed boots on stopped hosts, three healthy original etcd members, the original API identity and fresh node Leases. Start the stopped workers when prompted. Never reinitialize the cluster or restore a snapshot as a routine restart step.

If a worker started early, leave it running. Repeat `recover` when prompted. The worker stage still checks its original identity, new boot over SSH and fresh Lease before restoring any workloads.

Repeat `recover` with inspection and execution access. The CLI removes owned cordons in control-plane then worker order. It waits for system Pods, DNS, storage and workloads. At `AwaitingData`, independently read the original application data. Review missed Jobs before accepting `--confirm-data --resume-schedules`.

Recovery checks disruption budgets and configured HTTPS health before each schedule resumes. After Jobs settle, it checks the baseline again. If this fails, keep traffic isolated. Some schedules may already be running. Inspect them, resolve the cause and recheck the data before repeating the same command. The CLI skips restored schedules. Only at `AwaitingExternal` should you restore traffic and reconcilers and attest with `--confirm-external`. An expired API credential can be replaced without changing the saved plan.

Run `verify` with the reader and inspection key. It records fresh observations locally without Kubernetes or host writes. A failed or unknown check or unresolved decision exits nonzero. Only an independently confirmed full outage can reach `Completed`. A verified partial run ends in `PartialRecovery`. Repeat verification to check current health. The terminal phase describes the historical outcome, so check the latest verification time, differences and exit code.

Planning and verification compare the named container and init-container image references on application and CoreDNS Pods with their Deployment templates. A mutable image tag cannot establish binary identity. Fresh plans also record the original values of untouched cordons, replica counts and schedules for individual diagnostics. Older runs retain their original configuration hash checks. Create a fresh plan before preparing a previously unstarted run.

## Interpreting results

| Exit | Meaning |
|---|---|
| 0 | The requested command succeeded. Check the saved phase when reading status. |
| 1 | Input or journal error, refused change, timeout or outstanding decision. Check the last checkpoint and pending operation. |
| 2 | Planning found blockers. The inspection is saved without an approval digest. Resolve the cause and create a new plan. |

An optional `healthCheck` uses the management host’s HTTPS trust store and sends no Kubernetes credentials. A direct 2xx result is recorded in the baseline. Redirects, untrusted certificates and failed requests block planning.

Direct scale-down can bypass disruption budgets. Review the downtime list separately from eviction blockers. The digest covers material intent, identity and evidence and excludes observation time and changing Lease timestamps. Pod replacement or a change to its spec or labels requires a fresh review. Earlier journal records remain readable. Create a new plan before relying on the revised checks. The local journal checksum detects accidental corruption. Rely on filesystem permissions to protect it from tampering.

## Limitations

The planner supports the tested kubeadm layout with CoreDNS, kube-proxy, Flannel and the NFS CSI node driver. It conservatively blocks unfamiliar components, CRDs, HPAs, unclassified workloads and potentially relevant fail-closed webhooks. This can flag a webhook even if its selectors would exclude the request. Turnaround checks the saved kubelet timers and effective systemd delay, reports short-lived host certificates and checks for free space of twice the observed etcd database size for each future copy. It cannot guarantee graceful shutdown, simulate every eviction or predict admission outcomes.

No cluster credentials, raw manifests or probe bodies are required for status. The journal contains infrastructure metadata and backup references. Keep the private lab directory, binaries, logs, keys, tokens, run databases and backups out of source control.
