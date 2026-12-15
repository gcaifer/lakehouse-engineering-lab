# ADR 0002 — Separate typed records from source fields

Accepted for Sub-milestone 1.3 on 2026-12-15.

## Context

Clean observations use dates and decimals. An invalid calendar day or a literal such as `abc` in a numeric column must survive until a consumer can inspect it. Tests also need an unchanged reference batch.

## Decision

Convert the eight frozen entity collections into independent, ordered dictionaries of strings and nulls. Add delivery metadata at conversion. Inject defects only into these copies. Keep the list of expected outcomes in a separate test-only manifest. A future writer should receive only the source dataset.

## Alternatives and rationale

Allowing arbitrary text in the domain models would force valid generation code to handle impossible dates. Changing fields during CSV writing would tie test scenarios to quoting, file splitting and storage. Conversion before injection makes each step independently testable.

## Consequences and limits

Both representations occupy memory. The source dictionaries are mutable, so editing them after injection can invalidate the manifest. Separation is a programming convention, not an access control boundary. Never serialize the complete injection result or log its manifest in ingestion. Keep the future completion manifest free of labels. When sorting and splitting CSV files, remap test positions to file and row coordinates before comparing downstream results.
