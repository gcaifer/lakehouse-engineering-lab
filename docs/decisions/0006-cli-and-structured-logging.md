# ADR 0006 — Local CLI and structured logging

Accepted for local execution in Step 1.4.4.

## Context

Operators need to initialize sources, execute deliveries, inspect pending work and verify files from a terminal. Automation needs stable machine-readable results, exit codes and safe diagnostics. The existing coordinator owns allocation, verification and recovery.

## Decision

Install `lakehouse-lab` through the package script entry point. Use Python 3.12 argparse, logging and JSON. Keep argument handling, rendering and process exit codes in `lakehouse_lab.cli`. Reuse `StateStore`, `execute_generation` and the independent delivery verifier.

Require explicit initialization, delivery mode and a caller-supplied request UUID. Read reference dimensions from the stored clean snapshot. The snapshot does not record the original seed, so operators repeat any custom seed for the initial batch. Leave explicit batch UUID and timestamp overrides in the Python API.

Emit successful command results on stdout and diagnostics on stderr. Text is the interactive default. JSON output produces one result document. JSON logging produces one event per line with UTC time and selected operational fields. Return manifest paths relative to the delivery root. Do not echo raw parser input, environment values, paths, record contents or anomaly truth in diagnostics. Use a per-invocation logger to avoid modifying a host application's logging handlers.

Use typed configuration and request conflict errors derived from the existing state exception. Keep the [exit-code table](../runbooks/local-generation.md#interpret-diagnostics) stable across releases. Callers can distinguish malformed requests, conflicts, integrity failures and I/O errors without parsing English messages.

## Alternatives and consequences

Click and Typer add dependencies for a command set that argparse already supports. Automatically allocating request IDs would make retries after a lost terminal response ambiguous. Explicit request IDs require operators to retain the UUID and original options.

Boundary events record outcomes and elapsed time. Stage-level telemetry and persistent log routing remain future work. A command can fail after publication or a state commit. Retry with the same identity according to [ADR 0005](0005-generation-coordination-and-recovery.md). The single-writer local filesystem assumptions remain in force.
