<!--
Licensed to the Apache Software Foundation (ASF) under one or more
contributor license agreements. See the NOTICE file distributed with
this work for additional information regarding copyright ownership.
The ASF licenses this file to You under the Apache License, Version 2.0
(the "License"); you may not use this file except in compliance with
the License. You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->

# Explain one plugin's selector and rule match on a gateway

Use this opt-in diagnostic when you know the input that a single plugin would
see. Send the sample to the **specific gateway instance** being investigated.
The endpoint reads that process's local base configuration. It runs no gateway
plugin chain, HTTP/RPC forwarding, upstream selection or authentication logic
on the sample.

## Enable for a management principal

The controller requires both flags below. They default to off. Restrict access
to the management plane and configure the existing management authentication
layer to set a trusted WebFlux principal. The principal's name must exactly
equal the configured value. A blank configuration, absent principal or
different identity gives HTTP 403. A request header alone cannot supply the
principal. The sample namespace must equal the gateway's configured namespace.

```yaml
shenyu:
  diagnostics:
    enabled: true
    route-explain:
      enabled: true
      principal: gateway-operator
```

The parent flag also enables the existing diagnostic bundle. Apply your
deployment's management access controls to that path too. The controller
does not supply a login flow.

The gateway starter normally uses `HealthFilter` (order `-99`) to dispatch
management requests locally. With both diagnostic flags on, a filter at
order `-98` also dispatches the exact endpoint path to the local WebFlux
handler when health checks are disabled or use other paths. Configure the
filter that supplies the management principal before both. When diagnostics
are off, existing gateway routing is unchanged. Only send samples to nodes
that have explicitly enabled this endpoint.

## Submit a sample

Send JSON to `POST /actuator/diagnostics/route-explain`. For example, on a
gateway configured with namespace `orders-dev` the request body could be

```json
{
  "namespace": "orders-dev",
  "plugin": "divide",
  "method": "GET",
  "effectivePath": "/orders/42",
  "headers": {"X-Region": "eu"},
  "query": {"version": "v2"},
  "cookies": {"mode": "beta"}
}
```

Use the effective raw path **after** prior rewrites. Include the context path
but no scheme, authority, query or fragment. Supply only the first value per
key. Query values are already decoded. Header keys ignore case. Query and
cookie names are case sensitive. Missing maps mean no values of that kind.
The management request's own headers and cookies never fill in sample values.
Use synthetic values rather than real credentials and keep management request
body logging disabled.

## Interpret the result

For the orders fixture in `RequestMatchingCorpusTest`, this selects
`orders` and `regional` with specificity-first matching. The rule matches on
method, header, query and cookie. Changing only `X-Region` to `us` selects
`fallback`. The regional rule then reports `MATCH`, `MISS`, `SKIPPED` and
`SKIPPED` in that order. Each response describes a fresh evaluation without
checking or modifying the live request-match caches.

The response includes the local namespace, plugin, JVM boot and observation
times, configured sort policy, and `match`. Use `diagnosticsBootId` to
correlate a report with the same gateway context's diagnostic bundle.
`observationAgeMs` measures time since the inspection began when the report
was assembled. It cannot establish the age of the configuration. The configured plugin sort is
metadata. It cannot establish the plugin's position in an active execution
graph. A stage reports its selected identifier and candidates in encounter
order. Each check includes a zero-based position, known source, operator and
result. There are no sample paths, field names, values, handles or configuration
bodies in the report.

- A candidate can be disabled, miss, win or lose on specificity, sort or
  encounter order. Normally the higher AND condition count takes precedence
  and the lower sort breaks a tie. OR specificity is zero. Sort-first reverses
  the two criteria. Equal priority keeps the earlier candidate.
- `SELECTOR_NOT_CONTINUED` selects the synthetic `default_rule`. A full-flow
  selector takes the last enabled rule without evaluating its conditions.
  Other rules are considered only for the winning selector.
- Supported sources are `uri`, `req_method`, `header`, `query` and `cookie`.
  Built-in operators include equality, prefix, suffix, contains, blank,
  RE2/J regex, Ant match/exclude and Spring pathPattern. Simple REST
  variables such as `/orders/{id}` are supported. Patterns with a colon or
  multiple wildcard/capture tokens within one segment other than `**` are
  deliberately unsupported.
- A reached check that needs a custom predicate, client address, clock,
  request body, inferred context, malformed pattern or other unsupported
  input produces `UNKNOWN`. No winner is claimed for that stage. `SKIPPED`
  marks checks after a short circuit or indeterminate result. The normal
  predicate SPI and shared pattern and request-match caches are never used.
- `SCOPE_MISMATCH` withholds candidate details for a foreign bucket. An
  unscoped legacy row belongs only to the system default namespace.
  `CONFIG_CHANGED` withholds both stages when a lifecycle write is active
  or the lifecycle stamp, cache generation, plugin, selector snapshot,
  sampled rules, namespace or sort policy changes during inspection.
  An unrelated cache update may also cause this outcome. Retry after sync.
  The local generation detects changes and does not identify an atomic
  revision. The response declares `atomicSnapshot=false`, `revision=UNKNOWN`
  and `freshness=UNKNOWN`. In-place edits may escape detection.
- When `shenyu.sync.websocket.revision-target` is configured, Rewrite can
  use a separately admitted revision. A Rewrite inspection then reports
  `source=REWRITE_REVISION` and `match.decision=UNSUPPORTED` with empty stages.
  No revision lease is acquired.

The `relatedSections` entries refer to sections of the same node's
diagnostic bundle. Check `config-lifecycle` and `config-digest` for
configuration evidence, `plugins` for execution paths and
[Divide eligibility](divide-upstream-eligibility.md) for local pool and
breaker evidence. A missing section means the evidence is unavailable. A match alone says nothing about upstream
availability, cached decisions, execution of a plugin, quota or connectivity.

## Limits

Input is capped at 16 KiB, with a raw path up to 2,048 characters and at most
32 keys per map (128 characters per name and 1,024 per value). The two stages
each allow 64 candidates, with at most 256 evaluated or skipped condition
positions across inspected candidates. An expression is limited to 512
characters. A scan over its limit yields `LIMIT_EXCEEDED` without a partial
winner. Two requests can read or inspect samples at once per controller.
Oversized input gives 413, malformed input 400, a read over five seconds
408, excess concurrent work 429 and a report over 64 KiB 422. Responses use `Cache-Control: no-store`.
