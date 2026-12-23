# Changelog

## [6.0.3](https://github.com/roadrunner-server/google-pub-sub/compare/v6.0.2...v6.0.3) (2026-12-23)


### Miscellaneous Chores

* **release:** prepare v6.0.3 release ([4bb357b](https://github.com/roadrunner-server/google-pub-sub/commit/4bb357b272c37b24c2b04023acad22f75cadcf43))

## 6.0.2 (2026-12-11)

### 🎯 Core

- 🐛 **OpenTelemetry trace headers**: Propagate Google Pub/Sub job trace headers case-insensitively with lowercase W3C and Jaeger keys on inject, guard injection with `IsRecording()`, and replace the SDK tracer fallback with `noop.NewTracerProvider()`. See [PR #282](https://github.com/roadrunner-server/google-pub-sub/pull/282) and [roadrunner#2491](https://github.com/roadrunner-server/roadrunner/issues/2491).
- 📦 **Dependencies**: Update `google.golang.org/grpc` to `v1.85.1`, OpenTelemetry packages to `v1.48.0`, test dependencies, and the Go toolchain in `go.mod`, `tests/go.mod`, and `go.work` to `go1.27.5`.

## 6.0.1 (2026-12-01)

### 🎯 Core

- ✨ **JSON v2**: Migrate JSON encoding and decoding to `encoding/json/v2`. The encoder writes empty headers as JSON objects and rejects invalid UTF-8 strings. See [PR #265](https://github.com/roadrunner-server/google-pub-sub/pull/265).
- 📦 **Dependencies**: Update `cloud.google.com/go/pubsub/v2` to `v2.9.0`, `google.golang.org/api` to `v0.317.0`, `google.golang.org/grpc` to `v1.85.0`, `github.com/roadrunner-server/api-plugins/v6` to `v6.0.0`, `github.com/roadrunner-server/endure/v2` to `v2.7.2`, `github.com/roadrunner-server/errors` to `v1.6.0`, `github.com/roadrunner-server/events` to `v1.1.0`, and the Go toolchain in `go.mod`, `tests/go.mod`, and `go.work` to `go1.27.4`. Update `tests/go.mod` dependencies (`api-go/v6` `v6.1.0`, `config/v6` `v6.0.1`, `goridge/v4` `v4.0.1`, `informer/v6` `v6.0.0`, `jobs/v6` `v6.1.2`, `logger/v6` `v6.0.1`, `pool/v2` `v2.0.1`, `resetter/v6` `v6.0.0`, `rpc/v6` `v6.0.1`, and `server/v6` `v6.0.0`).
