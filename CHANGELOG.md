# Upcoming

## Breaking changes

- Remove support for Azure queues due to the deprecation of the `azure_storage_queues` crate
- Delete the `QueueBuilder` type and `QueueBackend` trait
  - The in-memory backend is now constructed using `InMemoryBackend::new_pair()`
  - Every other backend now has its own builder type now
- Change signature of `Error::generic` to allow more parameter types (use
  `impl Into<Box<dyn std::error::Error + Send + Sync>>` instead of
  `impl std::error::Error + Send + Sync + 'static`)
- The batch-sending methods now return `Result<BatchResult>` instead of `Result<()>`,
  to be able to represent partially-successful batch send operations
- Add the `tcp_config` field to `RedisConfig`, holding the TCP keepalive, `TCP_NODELAY` and
  `SO_LINGER` settings of the Redis connections

## Additions

- Enable TCP keepalive on Redis connections by default, so a consumer blocked on a half-open
  connection gets an error instead of waiting forever

## Bug fixes

- RabbitMQ producers wait for a publisher confirm before `send` returns, and surface a broker
  nack or an unroutable mandatory message as an error

# 0.3.0

## Breaking changes

- Remove `QueueError::Unsupported`
  - This variant was never constructed inside `omniqueue`
- Rename `aws_config` to `sqs_config` and use `aws_sdk_sqs::Config`

## Additions

- Add `QueueError::PayloadTooLarge`

# 0.2.0

This release is a big one, and we are considering omniqueue out of early development now.
You can expect the API to change much less in the coming releases compared to this one.

## Breaking changes

- **redis: Some implementation changes mean that this backend is runtime-incompatible with the same backend in omniqueue 0.1**
- Revise the public module structure to shorten import paths and make the docs easier to navigate
- Revise the public API to require fewer trait imports for common usage
- Rename a few types and traits
  - Most notably, `MemoryQueueBackend` is now named `InMemoryBackend`
  - Everything else should be easily found by searching for the old names
- Remove custom encoders / decoders
  - Custom encoding can be handled more efficiently by wrapping omniqueue's
    `raw` send / receive interfaces into a custom higher-level interface
- Update and prune dependency tree
- Switch omniqueue's public traits from `async_trait` to [native async-in-traits][]
- Simplify generic bounds (only matters if you were using omniqueue in generic code)

## Additions

- Add a backend for Google Cloud's Pub/Sub queue (`gcp_pubsub` feature / module)
- Add some documentation
- Introduce an `omniqueue::Result` type alias

[native async-in-traits]: https://blog.rust-lang.org/2023/12/21/async-fn-rpit-in-traits.html

# 0.1.0

Initial release.
