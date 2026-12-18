# Contributing to Turnaround

A useful change helps an operator prepare for a planned outage, safely cancel one, or understand and verify a saved run. Describe the operator decision or failure your change addresses.

## Local checks

Use Go 1.26.1 or newer, Make, Bash and a C compiler for the race detector.

```sh
make check
make build helper
bin/kubectl-turnaround --help
```

The checks run Go tests with the race detector, vet, formatting and shell syntax checks. The build produces the local plugin and a Linux ARM64 helper for the lab. These commands need no cluster credentials.

## Pull requests

- Keep changes focused. For a safety fix, include a regression test or a reproducible lab procedure that shows the unsafe decision and the expected result.
- Explain any impact on existing journals, interrupted operations and the ability to undo a change. Update the operator instructions when behavior changes.
- Report which checks you ran and where. Use the [disposable lab](test/lab/README.md) for operations that require real infrastructure. Its scripts can interrupt service and modify hosts.
- Keep credentials, journals, host identities, snapshots and raw logs out of commits and issues. Report vulnerabilities [privately](SECURITY.md).
