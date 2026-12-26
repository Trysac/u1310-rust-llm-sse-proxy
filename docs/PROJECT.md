# Project record

## Objective

SSE streaming proxy for LLM APIs with per-client token quotas, clean stream cut-off, retries and Prometheus metrics

## Scope

- In scope: the public API documented in [README.md](../README.md), documented and tested.
- Out of scope: anything that needs dependencies or I/O without an accepted ADR.

## Timeline

| Date | Event |
|---|---|
| 2026 | Repository created from the factory utility template. |

## Effort metrics

Measured values only; a value that has not been measured stays "pending measurement".

| Metric | Value |
|---|---|
| Tokens (input / output) | 2419307 / 386136 |
| Hours (human) | pending measurement |
| Cost (USD) | 3.0478 |

## Factory run u1310 (measured from API usage)

| Date (UTC) | Phase | Model | Batch | Input | Output | Cache write | Cache read | Cost (USD) |
|---|---|---|---|---|---|---|---|---|
| 2026-12-15 | generation | glm-5.3 | yes | 2964 | 128000 | 0 | 1344 | 0.5677 |
| 2026-12-16 | generation | glm-5.3 | yes | 4308 | 93153 | 0 | 0 | 0.4159 |
| 2026-12-16 | fix-1 | glm-5.3 | no | 274303 | 70994 | 0 | 812288 | 0.9076 |
| 2026-12-16 | fix-2 | glm-5.3 | no | 57831 | 22538 | 0 | 154944 | 0.2204 |
| 2026-12-16 | fix-3 | glm-5.3 | no | 336082 | 55451 | 0 | 752704 | 0.9102 |
| 2026-12-17 | audit | deepseek-v4.1-flash-1017 | no | 0 | 0 | 0 | 0 | 0.0000 |
| 2026-12-17 | docs | deepseek-v4.1-flash-1017 | no | 22539 | 16000 | 0 | 0 | 0.0260 |

Total: $3.0478. Prices: huawei line, as measured by its adapter. Providers serve the current version of each model id, so the date tells which version answered; versions, launch stages and price sources per line are in the factory's model register (docs/MODELS.md).

### Run summary

| Field | Value |
|---|---|
| Configuration | config-1 |
| Generation model | glm-5.3 |
| Generation effort | low |
| Fix rounds | 0 |
| Elapsed (queue to ready) | 2407.0 min |

| Round | Gate results |
|---|---|
| 0 | format ok, lint failed, format ok, lint ok, semgrep ok, tests ok, docs ok, secrets ok, audit ok, osv ok |
| 1 | format ok, lint failed |
| 2 | format ok, lint failed |
| 3 | format ok, lint failed |
| 4 | run by hand on 2026-12-26, on Linux: every gate ok |
