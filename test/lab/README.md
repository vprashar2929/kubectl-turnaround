# Disposable kubeadm lab

This lab runs Turnaround against a disposable cluster. **The lab scripts create and modify infrastructure.** Run them from the project root only against the dedicated `m1km-*` Lima guests. All Kubernetes setup uses the private `.lab/admin` file. No command needs to change the user's current Kubernetes context.

## Repeat an inspection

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

Keep every host running at `ReadyForShutdown`. Start cancellation. For this fixture the first `abort` returns exit 1 with `explicit schedule decision required` after the writer is Ready. On any other error, inspect the journal before proceeding.

```bash
kubectl turnaround abort "${access[@]}"
kubectl --kubeconfig .lab/admin get --raw /api/v1/namespaces/orders/services/orders:80/proxy/order | cmp - .lab/order
```

After a successful comparison and review of missed Jobs, run `kubectl turnaround abort "${access[@]}" --resume-schedules`. Check for `Aborted` and no pending intent. Expect one Ready web replica, zero parked replicas, only `paused` suspended and only worker 1 cordoned.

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
- Guest root access is used for lab installation only. The SSH account runs `/usr/local/sbin/turnaround-helper inspect-v1` as a forced command with forwarding disabled. Only the control planes accept the separate snapshot key, also tied to one forced command. Its helper checks fixed files, service state and the local etcd endpoint with mutual TLS. Keep bootstrap logs, the admin file, SSH keys and all other `.lab` contents private.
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

The following results come from the development lab before the Turnaround rename. The checks above cover inspection. The disruptive rehearsals were run separately with the procedure in [Rehearse and cancel](#rehearse-and-cancel).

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

### Limits of the evidence

The last five runs all ended in `Aborted` with no outstanding operation. Two reached `ReadyForShutdown`. The off-cluster snapshots reopened with matching checksums and revisions. No VM was powered off.

The application checks used the Kubernetes Service proxy. External HTTPS errors and incorrect replacement storage were simulated. A server-side dry run rejected a stale patch. A real delayed commit was not reproduced.

The lab required a restart of the existing `lab-routes.service` on the guests after peer routes disappeared. Check connectivity before each rehearsal. Cold recovery, snapshot restore and a handoff to another person with independent access remain unverified.
