---
name: api-evolution
description: Use when adding or changing CRD fields, types, or validation in pkg/apis of agent-operator — additive-only v1alpha1, reserved-field pattern, whole-spec revision snapshots, CEL validation, KAL idioms, legacy dual-track guarantees
---

# API Evolution (agent.managed.io/v1alpha1)

Red lines: `docs/architecture.md` §12 and
`docs/managed-agents-spec.md` §9. Roadmap and reserved-field inventory:
`docs/unimplemented-features.md`.

## Additive-only

- **Allowed**: new optional fields (`+optional`, `omitempty`, pointer or
  slice), new CRDs, new enum values that legacy clients never send.
- **Never**: remove or rename fields, change the semantics of an
  existing field, make an optional field required, tighten validation
  so previously-valid objects are rejected.
- `ManagedAgent.spec.image` is optional since Phase 3 (spec-level CEL:
  image or harness); `AgentPolicy.spec.egress` stays `[]EgressRule`
  (CIDR) — the domain whitelist is the additive `allowedEgressDomains`
  field.
- High-frequency events never enter CRD status — pointers/summaries
  only (`sessionID`, `eventSequence`, `lastEventID`, token usage).

## Reserved-field pattern

A reserved field exists in the API, validates, and is snapshotted into
AgentRevisions, but **no controller reads it** until its phase:

- `ManagedAgent.spec.runtimeRef` / `AgentSession.spec.runtimeRef` —
  inert until Phase 2.5 (AgentRuntime CRD + adapters).
- `ManagedAgent.spec.harness.ref` — inert until the later-phase
  AgentHarness CRD; inline harness fields are the Phase 3 path.

When adding a reserved field: mark `+optional`, document the phase in
the field comment, and add it to `docs/unimplemented-features.md`.
Reserved fields must not alter legacy behavior.

## Revision snapshots cover the whole spec

`pkg/agent/revision.go` `SpecHash` hashes the whole-spec JSON, so every
additive field is automatically covered by AgentRevision snapshots —
no per-field wiring. Regression tests
(`pkg/agent/revision_snapshot_test.go`) pin this, including absence of
new keys in legacy raw JSON. Run them after any type change.

## CEL validation patterns

Cross-field rules live on the parent type as
`+kubebuilder:validation:XValidation` with `has()` guards so absent
optional fields never fail validation. Real examples
(`agenttask_types.go`):

```go
// +kubebuilder:validation:XValidation:rule="!has(self.execution) || self.execution.mode != 'append-to-session' || has(self.sessionRef)",message="execution.mode append-to-session requires sessionRef"
// +kubebuilder:validation:XValidation:rule="!has(self.execution) || self.execution.mode != 'create-session' || !has(self.sessionRef)",message="execution.mode create-session must not set sessionRef; it provisions its own session"
```

New rules must accept every previously-valid object (additive-only
applies to validation too). The `pkg/apiscompat` envtest suites pin
schema compatibility — extend them with the new acceptance/rejection
cases.

## KAL idioms (.golangci-kal.yml, enforced by make check-api)

- **nodurations**: no `metav1.Duration` or `"2h"` strings — use
  `*int64` seconds fields named `...Seconds`
  (`idleTimeoutSeconds`, `maxLifetimeSeconds`, `maxDurationSeconds`).
- **nofloats**: no float fields — decimal strings
  (`AgentQuota.spec.estimatedCostPerDay`, model temperature).
- **nomaps**: no map fields — use lists of named entries.
- **commentstart / jsontags / optionalorrequired / statusoptional /
  statussubresource**: every field documented (comment starts with the
  field name), JSON tags camelCase, every field explicitly `+optional`
  or `+required`, status fields optional, status subresource enabled.
- **Documented exemptions** (do not "fix" these): `nobools` is off —
  `AgentToolSpec.Enabled *bool` is approved design; `nophase` is off —
  `Status.Phase` on ManagedAgent/AgentTask/AgentSession is the
  established contract controllers and e2e assert on.

Convention only (not KAL-enforced — the `conditions` linter is not in
the `.golangci-kal.yml` enable list): status conditions use
`+listType=map` + `+listMapKey=type` with `metav1.Condition`.

## Legacy dual-track

New behavior is opt-in; legacy paths stay byte-identical:

- `AgentSession.IsEventMode()` returns true only when `environmentRef`
  or `execution` is set. Sessions without them keep Active/Idle +
  ContextPath/BoundPod/LastActiveTime PVC continuity.
- Legacy AgentTask dispatch (POST /tasks → poll → callback / finalizer /
  retry / timeout) is unchanged; `spec.input` stays an opaque
  RawExtension. With the event store disabled, session-mode tasks fall
  back to legacy dispatch.
- Pin legacy behavior with regression tests (apiscompat schema suites,
  snapshot key-absence tests) before and after the change.

## After any type change

Run the API gate block from the `test-gates` skill: `make generate
manifests`, `make check-api`, `make helm-sync`, `make docs`, `make
bundle`, drift checks — and commit every regenerated artifact.
