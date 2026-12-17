# Depend on http-body for the streaming response body

Status: accepted (hand fix, pending human review)

## Context

The proxy must forward each SSE event to the client as soon as it arrives. Axum builds a streaming response from a type that implements the `http_body::Body` trait, whose `poll_frame` method returns `http_body::Frame`. Axum re-exports the trait but not `Frame`, and the allowed dependency set has no `futures` crate, so `Body::from_stream` cannot be used with a Tokio channel.

## Decision

Add `http-body` 1.x as a direct dependency and implement `ChannelBody` over a Tokio `mpsc` receiver in `src/proxy.rs`, one message per frame. The crate is already part of the dependency graph through axum, so it adds no new code to the build and no new license or advisory surface.

## Consequences

The channel-backed body keeps memory bounded by the channel capacity, which is what the slow-client requirement needs. The version range must stay compatible with the one axum uses; Dependabot keeps both in step.
