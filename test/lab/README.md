# Disposable kubeadm lab

This lab runs Turnaround against a disposable cluster. **The lab scripts create and modify infrastructure.** Run them from the project root only against the dedicated `m1km-*` Lima guests. All Kubernetes setup uses the private `.lab/admin` file. No command needs to change the user's current Kubernetes context.

## First inspection

With the lab already running, use its kubeconfig directly. No input refresh is needed.

```sh
make build
KUBECONFIG="$PWD/.lab/admin" bin/kubectl-turnaround plan --journal .lab/runs.db
```

Expect three control planes, two workers, workload and volume summaries, and **Blocked** with exit **2**. This read-only inspection saves a local record without an approval digest. Use `bin/kubectl-turnaround status --offline --journal .lab/runs.db --run ID` with the printed ID.

## Repeat an inspection

For a complete plan with the lab's pinned hosts, separate identities, backup evidence and restart deadline, run the following.

```sh
make build
bash test/lab/plan.sh
bin/kubectl-turnaround status --offline --journal .lab/runs.db
```

The lab issues one-hour credentials and uses four-hour backup evidence. If either expires or the deadline passes, run `bash test/lab/inputs.sh`. This lab-only step applies the reader and reviewer RBAC, obtains new tokens, checks the console, compares an independent copy of the quiescent order against the expected value and writes new fixture evidence and a next-day restart deadline. The fixed-membership and external-reconciler attestations apply only to this isolated lab. Do not use this generator as evidence for a real application.

## Rehearse and cancel

**This takes the orders service and CoreDNS down.** Use only the isolated five-node fixture with its external hub running. To upgrade an existing lab between runs, run `make build`, `bash test/lab/helper.sh` and `bash test/lab/inputs.sh` before planning. During a run, use `bash test/lab/inputs.sh --credentials-only` to renew expired tokens without replacing the reviewed evidence.

`inputs.sh` calls `vault.sh` to create or reopen a 512 MiB AES-256 encrypted APFS sparse image. This disposable lab keeps its generated passphrase beside the image under the private FileVault-protected `.lab` directory. Use separate key custody for real backups. Reopen the volume with `bash test/lab/vault.sh` after a management host restart. The journal stays on the management disk. Treat snapshots as cluster secrets.

In Bash, review the plan, order backup and downtime list. Set `RUN_ID` and `PLAN_DIGEST` to the printed values. Only give the two confirmations after checking the encrypted mount and isolation of traffic, writers and reconcilers.

```bash
export PATH="$PWD/bin:$PWD/.lab:$PATH"
bash test/lab/plan.sh
# After review, set RUN_ID and PLAN_DIGEST from that plan.
access=(--run "$RUN_ID" --journal .lab/runs.db --identity .lab/inspect
        --kubeconfig .lab/reader --execution-kubeconfig .lab/reviewer)
kubectl turnaround prepare "${access[@]}" --evidence .lab/evidence.json \
  --approve "$PLAN_DIGEST" --approve-downtime orders/Deployment/web \
  --snapshot-identity .lab/snapshot --confirm-encrypted-store --confirm-isolation
kubectl turnaround status --offline --run "$RUN_ID" --journal .lab/runs.db
```

To rehearse cancellation, keep every host running at `ReadyForShutdown`. For a live outage, skip the cancellation steps and follow [Shut down and recover](#shut-down-and-recover). For this fixture the first `abort` returns exit 1 with `explicit schedule decision required` after the writer is Ready. On any other error, inspect the journal before proceeding.

```bash
kubectl turnaround abort "${access[@]}"
kubectl --kubeconfig .lab/admin get --raw /api/v1/namespaces/orders/services/orders:80/proxy/order | cmp - .lab/order
```

After a successful comparison and review of missed Jobs, run `kubectl turnaround abort "${access[@]}" --resume-schedules`. Check for `Aborted` and no pending intent. Expect one Ready web replica, zero parked replicas, only `paused` suspended and only worker 1 cordoned.

## Shut down and recover

**Only for the disposable lab. These steps switch off five real VMs.** Keep the hub running. Complete the preparation steps above through `ReadyForShutdown`. Use the same Bash session with the lab tools on PATH. Check the host list, storage, network routes, clock synchronization and management access. Set `CLUSTER_UID` to the reviewed kube-system UID from the run. Protect the dedicated power key.

```bash
run=(--run "$RUN_ID" --journal .lab/runs.db)
read_access=(--kubeconfig .lab/reader --identity .lab/inspect)
kubectl turnaround status --offline "${run[@]}"
kubectl turnaround shutdown "${run[@]}" --confirm-cluster "$CLUSTER_UID" \
  --power-identity .lab/power "${read_access[@]}"
limactl list
```

Check the pending name in the journal. For example, when the independent console shows `m1km-worker1` as `Stopped`, record that specific observation.

```bash
kubectl turnaround shutdown "${run[@]}" --confirm-cluster "$CLUSTER_UID" \
  --confirm-off lima-m1km-worker1
```

For a partial exercise, choose recovery here. For the full outage repeat the request and confirmation separately for worker 2, then cp1, cp2 and cp3 in order. Use the exact pending node name each time. Omit `"${read_access[@]}"` for cp2 and cp3 to demonstrate independence from the API. Confirm five stopped VMs and `Offline` before maintenance. For a lost SSH connection follow the [operator guide](../../docs/operations.md#shut-down-from-a-reviewed-drain).

```bash
kubectl turnaround status --offline "${run[@]}"
kubectl turnaround recover "${run[@]}"
```

Read the prompt. Start **only** the stopped control planes using Lima, for example `limactl start --tty=false m1km-cp1`. Start all of them before repeating `kubectl turnaround recover "${run[@]}" "${read_access[@]}"`. Allow time for the API and all three original etcd members. If a check fails, inspect the saved reason and retry after resolving it. Once prompted, start the stopped workers the same way. Confirm that every guest retained its original address and routes.

```bash
kubectl turnaround recover "${access[@]}"
kubectl --kubeconfig .lab/admin get --raw /api/v1/namespaces/orders/services/orders:80/proxy/order | cmp - .lab/order
kubectl --kubeconfig .lab/admin -n orders get cronjobs,jobs
```

Stop if the run has not reached `AwaitingData` or the comparison failed. Only after checking the order and missed Jobs, run `kubectl turnaround recover "${access[@]}" --confirm-data --resume-schedules`. At `AwaitingExternal`, check that traffic and reconcilers are in the approved state. This fixture has no external traffic or reconcilers.

```bash
kubectl turnaround recover "${run[@]}" "${read_access[@]}" --confirm-external
kubectl turnaround verify "${run[@]}" "${read_access[@]}" --json
```

Expect `Passed` and the correct outcome, either `PartialRecovery` or `Completed`. Repeat recovery and verification. Check the original order again, the preserved scheduling and workload state described above and the previous boot logs on each restarted guest, for example `limactl shell m1km-cp1 -- sudo -n journalctl -b -1 -u kubelet -u systemd-poweroff.service`.

### Recovery regression checks

- For the one-worker exercise, choose recovery and start worker 1 before repeating `recover` for control-plane verification. Wait until Kubernetes reports the new worker boot ID. The first inspection should verify the control planes. The next one must verify the worker over SSH and check its Lease before restoring workloads.
- To test the traffic decision, use a controlled, trusted HTTPS endpoint in a separate lab plan. Return 200 while `nightly` is suspended and 503 once it resumes. Expect recovery to stay at `AwaitingData` with traffic isolated. Restore the 200 response, recheck the order and retry. Expect `AwaitingExternal` without a second patch to `nightly`. The default fixture has no external HTTPS endpoint.

## Rebuild from fresh guests

The tested environment uses Apple Silicon, Lima with VZ, kubectl, jq, curl, OpenSSH, OpenSSL, Go, Make and standard macOS utilities. Allocate 11 GiB of guest RAM and six sparse 14 GiB disks. Use a FileVault-protected management disk with working VM-to-host routing. No host directories are mounted in guests. The inventory depends on the original VM identities and IP addresses.

Start in a clean checkout with no existing `m1km-*` guests. To retire an old lab, first confirm ownership and preserve needed evidence. Use Lima's instance management tools for only the six listed guests. Deleting their disks also deletes their state. Never point bootstrap at an existing cluster.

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
bash test/lab/tools.sh
bash test/lab/helper.sh
bash test/lab/fixture.sh
bash test/lab/inputs.sh
make build
bash test/lab/plan.sh
```

- The hub hosts HAProxy and a dedicated NFS export. It stays online independently of Kubernetes. Routes use the guests' existing gateway to reach VZ peers. On the tested Mac, direct peer ARP failed. The setup leaves the host network configuration unchanged.
- Cluster guests use `lima0` for their node IPs and Flannel. The bootstrap installs the pinned Flannel manifest and NFS CSI node components for a statically bound, retained PV. If the BusyBox pull is unavailable, import a trusted local Linux ARM64 `busybox:1.36` image to each worker using `docker save busybox:1.36 | limactl shell m1km-worker1 -- sudo -n ctr -n k8s.io images import -` and the equivalent for worker 2.
- Guest root access is used for lab installation only. The SSH account uses separate forced commands for `turnaround-helper inspect-v1` and `poweroff-v1` with forwarding disabled. Only the control planes accept the separate snapshot key, also tied to one forced command. Its helper checks fixed files, service state and the local etcd endpoint with mutual TLS. Keep bootstrap logs, the admin file, SSH keys and all other `.lab` contents private.
- The installer uses versioned upstream sources. Lima verified the Ubuntu image digest in this run. The scripts check the Kubernetes package signing key fingerprint and etcd archive digests. Record any version changes before interpreting results. The setup is specific to this lab.

## Acceptance checks

```sh
bash test/lab/remount.sh
bash test/lab/cni-check.sh
bash test/lab/acceptance.sh
```

These checks modify the fixture. Run them between rehearsals only. The first script temporarily scales only the disposable orders writer to zero and restores it. It confirms the actual host mount disappears, then reads the original order through the Service after remount. The [NFS CSI driver](https://github.com/kubernetes-csi/csi-driver-nfs/blob/master/deploy/csi-nfs-driverinfo.yaml) has `attachRequired: false`, so missing VolumeAttachments alone would be inadequate evidence.

The CNI check evicts the Flannel Pod on the already cordoned lab worker and waits for a distinct Ready replacement. The acceptance harness intentionally creates a temporary CoreDNS budget and a validating webhook matching one lab worker. It removes both fixtures after the negative test. If interrupted before cleanup, inspect `m1km-dns` in `kube-system` and `m1km-dependency` in the lab before retrying. The planner never edits either policy.

The harness compares workload and node state before and after, tests a wrong SSH pin and denied execution permissions, and checks the digest across fresh observations. It independently reads machine and boot IDs through Lima for all five hosts and checks both the health response and the original order through the Service. The offline test uses macOS sandboxing to deny networking for both CLI entrypoints. It compares their output byte-for-byte with the saved report, then independently matches the host list to Lima.

## Validation results

The automated checks cover inspection. Preparation, cancellation and live outages were exercised separately on the same lab.

| Component | Observed configuration |
|---|---|
| Hypervisor | Lima 2.3.1, VZ, ARM64, five cluster VMs plus one infrastructure VM |
| Hosts | Ubuntu Server 24.04.5 LTS, kernel 6.8.0-147-generic, containerd 2.2.1 |
| Kubernetes | kubeadm, kubelet and Kubernetes 1.35.12, three stacked control planes, two workers, etcd 3.6.6 |
| Networking and storage | Flannel 0.28.11, NFS CSI 4.13.6 with a dedicated external export |
| Management | Go 1.26.1, client-go 0.35.12, kubectl 1.34.1, etcd tools 3.6.6 |
| Shutdown timing | All five inspected hosts reported 25s total, 15s critical and a 30s systemd delay |

### What passed

- **Planning.** All five hosts matched the VM console. A wrong host key, insufficient permissions, a disruption budget and a fail-closed admission webhook each blocked approval. A reader with networking denied could retrieve the saved plan.
- **Preparation.** The CLI exported the snapshot before its first cluster change. Unreadable, corrupted and incomplete snapshots stopped preparation. Full rehearsals ended with every node cordoned and only DaemonSet and static mirror Pods bound.
- **Interruption.** A test build interrupted the process before and after each of six forward and six reverse patches. All 24 restarts reconciled their saved intent. A late disruption budget blocked a retry. A replacement Flannel Pod on the same node allowed cancellation to continue.
- **Cancellation.** A competing Job and a lingering NFS mount each prevented the writer from restarting. The final rehearsal restored the original order byte for byte. The existing cordon, paused CronJob and zero-replica Deployment stayed in place.

- **Partial outage.** After one worker shutdown, abort and repeated power requests were refused. The worker returned with a new boot ID. The original cordon and application data survived. Verification recorded `PartialRecovery`.
- **Two full outages.** In each exercise Lima showed all five cluster guests stopped and the hub running. The final two requests used direct SSH without Kubernetes credentials. With networking denied, offline status and the initial recovery prompt worked. An early retry stopped while the API was unavailable. On the second cold start Flannel timed out reaching Kubernetes. The CLI held the writer at zero until networking and CoreDNS recovered. After manual startup, all original members and machines returned with new host boot IDs. The Service returned the expected order before schedule release. Repeating recovery left the journal unchanged. Fresh verification recorded `Completed`.
- **Follow-up outages.** One worker restarted before control-plane inspection. Recovery verified its new boot at the worker stage and recorded `PartialRecovery`. A further five-VM outage reached `Completed` after an early API readiness refusal. Both runs preserved the original order, cordon, zero replicas and paused schedule. In isolated replays, changed Pod images blocked verification, and HTTP 503 or changed disruption budgets after schedule release prevented the traffic prompt. Retrying a lost patch response did not issue a duplicate patch.

### Limits of the evidence

The same operator exercised both sides of the outage. An independent handoff and an etcd snapshot restore remain untested. Prior boot logs showed kubelet recognizing shutdown and systemd completing power-off. This does not establish application-level durability beyond the lab record.

The application checks used the Kubernetes Service proxy. External HTTPS errors and incorrect replacement storage were simulated. A server-side dry run rejected a stale patch. A real delayed commit was not reproduced.

The lab previously lost peer routes and experienced clock drift. Check `lab-routes.service`, guest clocks and connectivity before each rehearsal. The guests retained their addresses and routes across the tested cold starts.
