# Contributing to Turnaround

A useful change helps an operator prepare for a whole-cluster shutdown or check that the cluster came back. Describe the decision or failure your change addresses.

## Local checks

Use Go 1.26.1 or newer, Make, Bash and a C compiler for the race detector. No cluster is needed.

```sh
make check
make build
```

## Pull requests

- Keep changes focused. For a new warning, link a real failure or the Kubernetes documentation behind it, and include a test.
- Turnaround must not change the cluster. Keep the check that refuses anything except GET requests.
- Say which checks you ran and where. The [disposable lab](test/lab/README.md) covers what tests cannot.
- Keep kubeconfigs, saved files and raw logs out of commits and issues. Report vulnerabilities [privately](SECURITY.md).
