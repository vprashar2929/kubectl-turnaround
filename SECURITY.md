# Security policy

Turnaround is experimental. Use a disposable cluster and review the current `main` branch before testing. There are no maintained release branches yet.

## Report a vulnerability

Use [GitHub private vulnerability reporting](https://github.com/vprashar2929/kubectl-turnaround/security/advisories/new). If the form is unavailable, open an issue requesting a private reporting channel. Leave out technical details until a maintainer establishes private contact.

In the private report, include the commit, affected command, expected behavior, observed impact and minimal reproduction steps using synthetic data. Examples include changes without approval, loss of ownership during cancellation, and exposure of cluster secrets.

Never attach kubeconfigs, private keys, tokens, raw journals, etcd snapshots or unredacted logs. A snapshot can contain every Secret in the cluster. Use placeholders for host addresses, cluster IDs and backup references.
