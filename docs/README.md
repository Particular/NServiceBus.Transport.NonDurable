# Engineering context

## About this repository

This repository implements the in-memory Non-Durable Transport for NServiceBus.

- `src/` — implementation and tests
- `.github/workflows/` — CI pipelines

## Start here

- [Component documentation](https://docs.particular.net/transports/non-durable/) — when the in-memory transport is appropriate and what it supports
- [Repository README](../README.md) — package overview and support links
- [Contributing](https://docs.particular.net/platform/contributing) — contribution process

## Upstream contracts

- [NServiceBus: message dispatchers](https://github.com/Particular/NServiceBus/blob/master/docs/message-dispatchers.md) — dispatch consistency, batching, and delivery properties
- [NServiceBus: message receivers](https://github.com/Particular/NServiceBus/blob/master/docs/message-receivers.md) — concurrency, cancellation, and shutdown
- [NServiceBus: for downstream components](https://github.com/Particular/NServiceBus/blob/master/docs/README.md#for-downstream-components) — the Core contracts relevant to this component

## Decisions and rationale

- [Architecture and design decisions](decisions/)

### Decisions recorded in pull requests

- Wait for an item directly in the receive pump so one arrival does not wake every waiting reader — [#29](https://github.com/Particular/NServiceBus.Transport.NonDurable/pull/29)

Keep this index current when a canonical source is added, replaced, or retired; link, do not copy.
