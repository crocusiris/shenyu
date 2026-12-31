# local-route-explanation

## Purpose

Explain an uncached selector and rule match for a hypothetical input at one
plugin boundary on the contacted gateway.

## Requirements

### Requirement: Authorize a bounded local read

The diagnostic MUST require both opt-ins, an explicitly named management
principal and the local namespace. It MUST NOT execute a plugin, forward
traffic, populate matching caches or sample a load balancer or breaker.

#### Scenario: Anonymous or foreign request

- **WHEN** the principal is absent or differs from the configured identity, or the namespace differs from the local gateway
- **THEN** deny access without returning configuration details

#### Scenario: Bounded and redacted output

- **WHEN** a sample has values in the raw path, headers, query or cookies
- **THEN** omit those values, field names, handles and predicate values from results
- **WHEN** candidate or condition capacity is exceeded
- **THEN** return an explicit limit result without a winner

### Requirement: Explain supported built-in decisions

Apply the gateway specificity, ordering, full-flow and default-rule behavior
to the local candidate lists. Explain condition positions in encounter order.

#### Scenario: Same path and different headers

- **WHEN** two samples differ only in an explicit routing field
- **THEN** evaluate them independently, showing each winner or miss and the priority reasons of losing matches

#### Scenario: Short circuit and unknown input

- **WHEN** a decisive AND or OR condition makes a later condition unnecessary
- **THEN** mark later conditions skipped
- **WHEN** an evaluated condition needs unsupported or invalid context
- **THEN** mark the stage unknown without naming a winner for that stage

#### Scenario: Changed or inconsistent observations

- **WHEN** a sampled configuration reference changes during inspection or an entry belongs to another scope
- **THEN** withhold candidate details and return the corresponding explicit reason
- **WHEN** no atomic configuration revision is available
- **THEN** identify the local observation time, process start time and unknown revision without implying freshness or atomicity

#### Scenario: Revision-aware Rewrite

- **WHEN** the WebSocket revision target is configured and the sample selects Rewrite
- **THEN** report unsupported revision-based matching without acquiring a lease or reporting a winner from the base cache

#### Scenario: Local dispatch and bounded admission

- **WHEN** the endpoint is enabled, including when the health filter is disabled or customized
- **THEN** dispatch the diagnostic path locally, also for unauthenticated and invalid requests
- **WHEN** a body exceeds 16 KiB, takes longer than five seconds or both inspection slots are occupied
- **THEN** reject it with 413, 408 or 429 respectively, release owned resources and avoid forwarding
- **WHEN** both stages complete
- **THEN** report the diagnostic boot identifier, observation time, age and related bundle sections without claiming that the node's configuration is fresh

#### Scenario: Compare against ordinary gateway dispatch

- **WHEN** the same selected configuration and input are evaluated by the diagnostic and the ordinary uncached matcher
- **THEN** the decision, selector and rule identifiers agree for all 13 shared orders samples
- **WHEN** a selector cache entry is reused across requests differing in a header, query value or cookie
- **THEN** the diagnostic recomputes each sample independently and leaves that entry unchanged
