# Security policy

Turnaround is experimental. Use a disposable cluster and review the current `main` branch before testing. There are no maintained release branches yet.

## Report a vulnerability

Use [GitHub private vulnerability reporting](https://github.com/vprashar2929/kubectl-turnaround/security/advisories/new). If the form is unavailable, open an issue requesting a private reporting channel. Leave out technical details until a maintainer establishes private contact.

In the private report, include the commit, affected command, expected behavior, observed impact and minimal reproduction steps using synthetic data. Examples include any change to the cluster and exposure of cluster secrets.

Never attach kubeconfigs, private keys, tokens or unredacted logs. Files saved by `plan` list your workloads, nodes and volumes. Replace those names with placeholders.
