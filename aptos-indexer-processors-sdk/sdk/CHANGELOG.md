# Aptos Indexer Processor SDK Changelog

All notable changes to theSDK will be captured in this file. This changelog is written by hand for now. It adheres to the format set out by [Keep a Changelog](https://keepachangelog.com/en/1.0.0/).

## 2.5.0 (2026-12-18)

- Updated `aptos-protos` and `aptos-transaction-filter` to an aptos-core revision with the ML-DSA-44 public key and signature types. Multisig transactions with a script payload now appear in the cleaned payload.
- Updated to Rust 1.100, which that aptos-core revision requires.

- Fixed decoding of `u256` and `i256` property map values. These branches deserialized the raw 32-byte little-endian BCS payload as `BigDecimal`, whose wire format never matches, so every `u256`/`i256` property value (token v1 type strings and token v2 numeric type 6) fell back to the raw hex string instead of its decimal representation.

## 2.2.1 (2026-03-02)

- Added exponential backoff with configurable jitter for transaction stream reconnects, using `tokio-retry`'s `ExponentialBackoff`. This mitigates GRPC rate limiting and prevents processor crash-loops during reconnection storms.
- **Breaking**: Reconnection settings (`timeout_secs`, `max_retries`, `initial_delay_ms`, `max_delay_ms`, `enable_jitter`) are now grouped under a `reconnection_config` field in `TransactionStreamConfig` instead of being top-level fields. The previous flat fields (`indexer_grpc_reconnection_timeout_secs`, `indexer_grpc_reconnection_max_retries`, `indexer_grpc_reconnection_retry_delay_ms`) are removed. Configs that omit the new section entirely will get sensible defaults.
- Added backoff delays to the inner retry loops in `get_stream_for_endpoint`, which previously had no delay between retries.
- Updated to Rust 1.93.1 and upgraded most dependencies.

## 0.2.0 (2025-12-09)

- Renamed `/readiness` endpoint to `/healthz`.
- Added support for the health endpoint for checking processors are making forward progress.
- `ServerArgs::run` now supports additional health checks via the new `run_with_health_checks` method.
- **Breaking**: `run_server_with_config` requires an additional `health_checks` argument now.

## 0.1.0

- Initial version at start of changelog.
