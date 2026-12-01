# Vendored external CRDs

Upstream agent-sandbox CRDs required by `pkg/task` envtest suites (the
operator provisions per-task Sandboxes from SandboxTemplates). Vendored so
CI does not depend on a local checkout.

- Source: https://github.com/kubernetes-sigs/agent-sandbox
- Pinned commit: `7ea8b7370a0b895a63255d1d4dcf60c8936bf363`
  (keep in sync with `AGENT_SANDBOX_REF` in `hack/install-agent-sandbox.sh`)

Refresh by copying `k8s/crds/agents.x-k8s.io_sandboxes.yaml` and
`k8s/crds/extensions.agents.x-k8s.io_sandboxtemplates.yaml` from the checkout
at the pinned commit. Only these two are needed: envtest installs CRDs only;
tests drive Sandbox status by hand (no sandbox controller).
