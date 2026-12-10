# Changelog

## [6.0.2](https://github.com/roadrunner-server/google-pub-sub/compare/v6.0.1...v6.0.2) (2026-12-10)


### Bug Fixes

* **otel:** propagate trace headers case-insensitively and use noop fallback ([#282](https://github.com/roadrunner-server/google-pub-sub/issues/282)) ([405f625](https://github.com/roadrunner-server/google-pub-sub/commit/405f6253e1595144dec6050470874823f03d2f60))

## 6.0.1 (2026-12-01)

### 🎯 Core

- ✨ **JSON v2**: Migrate JSON encoding and decoding to `encoding/json/v2`. The encoder writes empty headers as JSON objects and rejects invalid UTF-8 strings. See [PR #265](https://github.com/roadrunner-server/google-pub-sub/pull/265).
- 📦 **Dependencies**: Update `cloud.google.com/go/pubsub/v2` to `v2.9.0`, `google.golang.org/api` to `v0.317.0`, `google.golang.org/grpc` to `v1.85.0`, `github.com/roadrunner-server/api-plugins/v6` to `v6.0.0`, `github.com/roadrunner-server/endure/v2` to `v2.7.2`, `github.com/roadrunner-server/errors` to `v1.6.0`, `github.com/roadrunner-server/events` to `v1.1.0`, and the Go toolchain in `go.mod`, `tests/go.mod`, and `go.work` to `go1.27.4`. Update `tests/go.mod` dependencies (`api-go/v6` `v6.1.0`, `config/v6` `v6.0.1`, `goridge/v4` `v4.0.1`, `informer/v6` `v6.0.0`, `jobs/v6` `v6.1.2`, `logger/v6` `v6.0.1`, `pool/v2` `v2.0.1`, `resetter/v6` `v6.0.0`, `rpc/v6` `v6.0.1`, and `server/v6` `v6.0.0`).
