# ADR 0001 — Modular Python architecture

Accepted for the foundation.

## Context

Field trial processing must remain testable on Ubuntu while targeting Databricks Free Edition.

## Decision and rationale

Use one installable package under src, with thin future job entry points. Accept explicit inputs in transformation functions. Keep storage, authentication and runtime settings at the boundary. This lets tests exercise the installed package without starting a workspace.

## Alternatives

Notebook-only development shortens initial exploration but couples logic to runtime state. Separate services would add deployment and communication overhead before the workflows need independent scaling.

## Consequences and limits

Developers must install the package before importing it. Future jobs must supply compatible dependencies. Local tests cannot establish serverless API compatibility or Unity Catalog permissions. Revisit deployment packaging when the first job is approved.
