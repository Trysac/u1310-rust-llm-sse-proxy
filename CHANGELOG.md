# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project
adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- `https://` upstreams, with verified certificates, and `with_root_certificate` for a private authority.
- Added: SSE streaming proxy with per-client token quotas, clean quota cut-off on an event boundary, pre-first-byte retries, Prometheus metrics and a built-in HTTP/1.1 upstream client.
- Initial project structure from the factory utility template.
