# Helm Chart + goruntime + tools.go Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 引入 prom-op 三项工程实践:helm chart(operator+toolserver)、GOMEMLIMIT 自动设置(internal/goruntime)、go.mod 锁定构建工具(scripts/tools.go),并把 kind-e2e 切换到 helm 安装路径。

**Architecture:** chart 放 `helm/agent-operator/`,CRD/RBAC rules 通过 `hack/helm-sync.sh` 从 controller-gen 产物(config/)同步,单一事实来源;goruntime 移植 prom-op 单文件并适配 logr;tools.go 用 `//go:build tools` blank import 把工具版本锁进 go.mod,Makefile 改模块内 `go install`。

**Tech Stack:** Go 1.26 / helm v4(本机已装)/ controller-runtime / automemlimit v1.0.2 / kind e2e。

**Spec:** `docs/superpowers/specs/2026-12-01-helm-goruntime-tools-design.md`

## Global Constraints

- go.mod 主模块 `go 1.26.0`;k8s 依赖 pin `v0.37.3`;code-generator 工具同 pin `v0.37.3`。
- 工具版本(与现 Makefile 一致):controller-gen `v0.22.0`、setup-envtest `v0.25.4-0.20261123171039-055e78270477`、golangci-lint `v2.15.0`。
- 所有 commit 用 `git commit -s`(DCO sign-off,用户要求)。
- 本机沙箱阻断 HTTPS 443:go 模块操作一律加 `GOPROXY=off`(所需模块已全部缓存);本地 e2e 的 agent-sandbox clone 用 `AGENT_SANDBOX_REPO=git@github.com:kubernetes-sigs/agent-sandbox.git`(SSH 可达)。CI 无此限制。
- `golangci-kube-api-linter` 保留 `golangci-lint custom` 构建(.custom-gcl.yml),不进 tools.go。
- chart 默认镜像与现 manifest 一致:`agent-operator:dev` / `agent-toolserver:dev`,`IfNotPresent`;toolserver PVC 默认 `ReadWriteMany/10Gi`(kind 覆写 RWO)。
- e2e 中 toolserver 保持 `default` namespace(framework 硬编码 `Namespace: "default"`,test/framework/framework.go:46)。
- helm release 名固定 `agent-operator`(fullname helper 在 release 名包含 chart 名时直接用 release 名,保证 e2e 的 `rollout status deployment/agent-operator` 不变)。

---

### Task 1: goruntime 移植

**Files:**
- Create: `internal/goruntime/memory.go`
- Test: `internal/goruntime/memory_test.go`
- Modify: `cmd/operator/main.go`(flag 区 ~line 31-37,logger 初始化后)
- Modify: `go.mod` / `go.sum`(新增 automemlimit)

**Interfaces:**
- Produces: `goruntime.SetMemLimit(logger logr.Logger, memlimitRatio float64)` — Task 3 的 helm values `operator.autoGomemlimitRatio` 映射到 flag `--auto-gomemlimit-ratio`。

- [ ] **Step 1: 添加依赖(离线缓存)**

```bash
GOPROXY=off go get github.com/KimMachineGun/automemlimit@v1.0.2
```

预期:go.mod 出现 `github.com/KimMachineGun/automemlimit v1.0.2`。若报缺模块,去掉 GOPROXY=off 并申请放开沙箱网络重试。

- [ ] **Step 2: 写失败测试**

`internal/goruntime/memory_test.go`:

```go
package goruntime

import (
	"runtime/debug"
	"testing"

	"github.com/go-logr/logr/testr"
)

func TestSetMemLimitDisabled(t *testing.T) {
	prev := debug.SetMemoryLimit(-1)
	t.Cleanup(func() { debug.SetMemoryLimit(prev) })
	SetMemLimit(testr.New(t), 0.0)
	if got := debug.SetMemoryLimit(-1); got != prev {
		t.Fatalf("ratio 0 must not change GOMEMLIMIT: prev=%d got=%d", prev, got)
	}
}

func TestSetMemLimitClampsAndSets(t *testing.T) {
	prev := debug.SetMemoryLimit(-1)
	t.Cleanup(func() { debug.SetMemoryLimit(prev) })
	// ratio >= 1 clamps to 1.0; FromCgroup/FromSystem fallback must yield a positive limit.
	SetMemLimit(testr.New(t), 2.0)
	if got := debug.SetMemoryLimit(-1); got <= 0 {
		t.Fatalf("expected positive GOMEMLIMIT, got %d", got)
	}
}
```

- [ ] **Step 3: 运行确认失败**

Run: `GOPROXY=off go test ./internal/goruntime/...`
预期:编译失败 `undefined: SetMemLimit`(测试文件已建包,实现缺失)。

- [ ] **Step 4: 实现 memory.go**

`internal/goruntime/memory.go`(移植 prom-op,Apache 头 + 来源注释,slog→logr):

```go
// Copyright The prometheus-operator Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Adapted from prometheus-operator internal/goruntime (slog -> logr).

package goruntime

import (
	"fmt"
	"runtime/debug"

	"github.com/KimMachineGun/automemlimit/memlimit"
	"github.com/go-logr/logr"
)

// SetMemLimit sets GOMEMLIMIT to memlimitRatio of the detected container
// (cgroup) or system memory. ratio <= 0 disables; ratio >= 1 clamps to 1.
func SetMemLimit(logger logr.Logger, memlimitRatio float64) {
	if memlimitRatio >= 1.0 {
		memlimitRatio = 1.0
	} else if memlimitRatio <= 0.0 {
		memlimitRatio = 0.0
	}

	// A ratio of 0 effectively disables auto memory limit.
	if memlimitRatio == 0.0 {
		return
	}

	if _, err := memlimit.Set(
		memlimit.WithRatio(memlimitRatio),
		memlimit.WithProvider(
			memlimit.ApplyFallback(
				memlimit.FromCgroup,
				memlimit.FromSystem,
			),
		),
	); err != nil {
		logger.Error(err, "Failed to set GOMEMLIMIT automatically", "component", "automemlimit")
	}

	logger.Info(fmt.Sprintf("GOMEMLIMIT set to %d", debug.SetMemoryLimit(-1)))
}
```

- [ ] **Step 5: 运行确认通过**

Run: `GOPROXY=off go test ./internal/goruntime/... -v`
预期:2 个测试 PASS。

- [ ] **Step 6: 接入 main.go**

`cmd/operator/main.go` import 块加 `"github.com/e2bgateway/agent-operator/internal/goruntime"`;flag 区(`flag.StringVar(&probeAddr, ...)` 之后)加:

```go
	var memlimitRatio float64
	flag.Float64Var(&memlimitRatio, "auto-gomemlimit-ratio", 0.0, "The ratio of reserved GOMEMLIMIT memory to the detected maximum container or system memory. The value should be greater than 0.0 and less than 1.0. Default: 0.0 (disabled).")
```

`ctrl.SetLogger(zap.New(zap.UseFlagOptions(&opts)))` 之后加:

```go
	goruntime.SetMemLimit(ctrl.Log, memlimitRatio)
```

- [ ] **Step 7: 构建 + 全量单测**

Run: `GOPROXY=off go build ./... && GOPROXY=off go test ./pkg/... ./internal/...`
预期:全部 ok。

- [ ] **Step 8: Commit**

```bash
git add internal/goruntime go.mod go.sum cmd/operator/main.go
git commit -s -m "feat: auto GOMEMLIMIT via internal/goruntime (prom-op port)"
```

---

### Task 2: scripts/tools.go + Makefile 模块内安装

**Files:**
- Create: `scripts/tools.go`
- Modify: `Makefile`(工具安装目标 ~line 182-196、k8s-gen 规则 ~line 80-81、VERSION 变量 ~line 25-27、CODE_GENERATOR_VERSION ~line 75)
- Modify: `go.mod` / `go.sum`
- Modify: `.github/workflows/checks.yaml`(envtest 步骤)

**Interfaces:**
- Produces: `bin/controller-gen`、`bin/setup-envtest`、`bin/golangci-lint`、`bin/{client,lister,informer,applyconfiguration}-gen` 均由主模块 go.mod 锁版;Task 5 的 checks.yaml 直接用 `bin/setup-envtest`。

- [ ] **Step 1: 写 scripts/tools.go**

```go
//go:build tools

// Package tools tracks dependencies for tools used in the build process.
// See https://github.com/golang/go/issues/25922
package tools

import (
	_ "github.com/golangci/golangci-lint/v2/cmd/golangci-lint"
	_ "k8s.io/code-generator/cmd/applyconfiguration-gen"
	_ "k8s.io/code-generator/cmd/client-gen"
	_ "k8s.io/code-generator/cmd/informer-gen"
	_ "k8s.io/code-generator/cmd/lister-gen"
	_ "sigs.k8s.io/controller-runtime/tools/setup-envtest"
	_ "sigs.k8s.io/controller-tools/cmd/controller-gen"
)
```

- [ ] **Step 2: 锁定工具版本并 tidy**

```bash
GOPROXY=off go get sigs.k8s.io/controller-tools@v0.22.0 \
  sigs.k8s.io/controller-runtime/tools/setup-envtest@v0.25.4-0.20261123171039-055e78270477 \
  github.com/golangci/golangci-lint/v2@v2.15.0 \
  k8s.io/code-generator@v0.37.3
GOPROXY=off go mod tidy
```

预期:go.mod 出现上述版本;tidy 不报缺模块(全部已缓存)。若失败,放开沙箱网络重试。

- [ ] **Step 3: Makefile 改模块内安装**

删除变量行:`CONTROLLER_GEN_VERSION ?= v0.22.0`、`SETUP_ENVTEST_VERSION ?= ...`、`GOLANGCI_LINT_VERSION ?= v2.15.0`、`CODE_GENERATOR_VERSION ?= v0.37.3`。

安装目标改为(去掉 `@$(..._VERSION)`):

```makefile
$(CONTROLLER_GEN): | $(TOOLS_BIN_DIR)
	GOBIN=$(TOOLS_BIN_DIR) go install sigs.k8s.io/controller-tools/cmd/controller-gen

$(SETUP_ENVTEST): | $(TOOLS_BIN_DIR)
	GOBIN=$(TOOLS_BIN_DIR) go install sigs.k8s.io/controller-runtime/tools/setup-envtest

$(GOLANGCI_LINT): | $(TOOLS_BIN_DIR)
	GOBIN=$(TOOLS_BIN_DIR) go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint
```

k8s-gen 模式规则改为:

```makefile
$(K8S_GEN_BINS): $(TOOLS_BIN_DIR)/%:
	GOBIN=$(TOOLS_BIN_DIR) go install k8s.io/code-generator/cmd/$*
```

`$(GOLANGCI_KAL): $(GOLANGCI_LINT)` 的 `custom` 构建保持不变。

- [ ] **Step 4: 验证工具链全绿且无生成物漂移**

```bash
rm -rf bin
GOPROXY=off make generate manifests lint check-api
git diff --exit-code pkg/ config/
```

预期:全部成功;`git diff` 退出 0(生成物与提交一致)。注意 `make generate/manifests` 会重跑 controller-gen,产物必须与现有一致。

- [ ] **Step 5: checks.yaml envtest 步骤改用模块内工具**

替换 `.github/workflows/checks.yaml` 的 envtest 步骤为:

```yaml
      - name: envtest
        run: |
          GOBIN=$PWD/bin go install sigs.k8s.io/controller-runtime/tools/setup-envtest
          KUBEBUILDER_ASSETS=$(bin/setup-envtest use 1.37.x -p path) go test ./pkg/agent/... ./pkg/tool/... ./pkg/task/... -count=1
```

- [ ] **Step 6: Commit**

```bash
git add scripts/tools.go Makefile go.mod go.sum .github/workflows/checks.yaml
git commit -s -m "build: pin build tools via scripts/tools.go (prom-op pattern)"
```

---

### Task 3: helm chart 骨架 + operator 模板 + helm-sync

**Files:**
- Create: `helm/agent-operator/Chart.yaml`、`values.yaml`、`README.md`、`.helmignore`
- Create: `helm/agent-operator/templates/_helpers.tpl`、`NOTES.txt`
- Create: `helm/agent-operator/templates/operator/{deployment,serviceaccount,clusterrolebinding,service}.yaml`
- Create: `hack/helm-sync.sh`(生成 `crds/*.yaml` 与 `templates/operator/clusterrole.yaml`)
- Modify: `Makefile`(新增 helm-sync / helm-lint 目标)

**Interfaces:**
- Consumes: Task 1 的 flag `--auto-gomemlimit-ratio`。
- Produces: values 键 `operator.{replicas,image.{repository,tag,pullPolicy},autoGomemlimitRatio,resources,nodeSelector,tolerations,affinity}`、`nameOverride`/`fullnameOverride`;helpers `agent-operator.fullname`/`agent-operator.labels`/`agent-operator.selectorLabels`;`make helm-sync`、`make helm-lint`。Task 4 用 `toolserver.*` values(本任务先占位定义),Task 5 用 helm install 命令。

- [ ] **Step 1: Chart.yaml / .helmignore / README.md**

`helm/agent-operator/Chart.yaml`:

```yaml
apiVersion: v2
name: agent-operator
description: Kubernetes managed agent platform (operator + tool server)
type: application
version: 0.1.0
appVersion: "0.1.0"
home: https://github.com/e2bgateway/agent-operator
sources:
  - https://github.com/e2bgateway/agent-operator
keywords:
  - operator
  - agent
maintainers:
  - name: dongjiang1989
    email: dongjiang1989@126.com
```

`helm/agent-operator/.helmignore`:

```
.DS_Store
.git/
*.tmpl.bak
```

`helm/agent-operator/README.md`:

```markdown
# agent-operator Helm chart

Installs the agent-operator (CRDs, RBAC, Deployment) and the optional agent
tool server.

## Install

    helm install agent-operator ./helm/agent-operator \
      -n agent-system --create-namespace

Use release name `agent-operator` so resource names match the kustomize
manifests (the e2e suite relies on this).

## CRDs

CRDs live in `crds/` and are synced from `config/crd/bases/` by
`make helm-sync`. Helm installs them on first install but **never upgrades or
deletes them**. To upgrade CRDs after a chart upgrade:

    kubectl apply -f config/crd/bases/

The upstream agent-sandbox CRDs (Sandbox/SandboxTemplate) are NOT part of this
chart; install them with `hack/install-agent-sandbox.sh` when sandboxed tasks
are needed.

## Tool server

Enabled by default (`toolserver.enabled`). For single-node kind clusters set
`--set toolserver.persistence.accessMode=ReadWriteOnce`. Set
`toolserver.namespace` to place it outside the release namespace (the e2e
suite uses `default`).
```

- [ ] **Step 2: values.yaml**

`helm/agent-operator/values.yaml`:

```yaml
nameOverride: ""
fullnameOverride: ""

operator:
  replicas: 1
  image:
    repository: agent-operator
    tag: dev
    pullPolicy: IfNotPresent
  # Ratio for automatic GOMEMLIMIT (0.0 disables; see internal/goruntime).
  autoGomemlimitRatio: 0.0
  resources:
    requests:
      cpu: 100m
      memory: 128Mi
    limits:
      cpu: "1"
      memory: 512Mi
  nodeSelector: {}
  tolerations: []
  affinity: {}

toolserver:
  enabled: true
  # Empty means the release namespace. The e2e suite sets "default".
  namespace: ""
  image:
    repository: agent-toolserver
    tag: dev
    pullPolicy: IfNotPresent
  persistence:
    accessMode: ReadWriteMany
    size: 10Gi
  search:
    # "" (bing, default), tavily, or searxng.
    provider: ""
    secretName: web-search-key
    configMapName: toolserver-search
```

- [ ] **Step 3: _helpers.tpl 与 NOTES.txt**

`helm/agent-operator/templates/_helpers.tpl`:

```
{{- define "agent-operator.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{- define "agent-operator.fullname" -}}
{{- if .Values.fullnameOverride }}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- $name := default .Chart.Name .Values.nameOverride }}
{{- if contains $name .Release.Name }}
{{- .Release.Name | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" }}
{{- end }}
{{- end }}
{{- end }}

{{- define "agent-operator.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{- define "agent-operator.labels" -}}
helm.sh/chart: {{ include "agent-operator.chart" . }}
{{ include "agent-operator.selectorLabels" . }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{- define "agent-operator.selectorLabels" -}}
app.kubernetes.io/name: {{ include "agent-operator.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}
```

`helm/agent-operator/templates/NOTES.txt`:

```
agent-operator {{ .Chart.AppVersion }} installed in namespace {{ .Release.Namespace }}.

Check the operator:
  kubectl -n {{ .Release.Namespace }} rollout status deployment/{{ include "agent-operator.fullname" . }}
{{ if .Values.toolserver.enabled }}
Tool server: {{ .Values.toolserver.namespace | default .Release.Namespace }}/agent-toolserver (port 8090).
{{ end }}
CRDs are installed but NOT upgraded by helm; see the chart README.
```

- [ ] **Step 4: operator 模板**

`templates/operator/serviceaccount.yaml`:

```yaml
apiVersion: v1
kind: ServiceAccount
metadata:
  name: {{ include "agent-operator.fullname" . }}
  namespace: {{ .Release.Namespace }}
  labels:
    {{- include "agent-operator.labels" . | nindent 4 }}
```

`templates/operator/clusterrolebinding.yaml`:

```yaml
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRoleBinding
metadata:
  name: {{ include "agent-operator.fullname" . }}
  labels:
    {{- include "agent-operator.labels" . | nindent 4 }}
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: ClusterRole
  name: {{ include "agent-operator.fullname" . }}
subjects:
  - kind: ServiceAccount
    name: {{ include "agent-operator.fullname" . }}
    namespace: {{ .Release.Namespace }}
```

`templates/operator/service.yaml`:

```yaml
apiVersion: v1
kind: Service
metadata:
  name: {{ include "agent-operator.fullname" . }}-metrics
  namespace: {{ .Release.Namespace }}
  labels:
    {{- include "agent-operator.labels" . | nindent 4 }}
spec:
  selector:
    {{- include "agent-operator.selectorLabels" . | nindent 4 }}
  ports:
    - name: metrics
      port: 8080
      targetPort: metrics
```

`templates/operator/deployment.yaml`:

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: {{ include "agent-operator.fullname" . }}
  namespace: {{ .Release.Namespace }}
  labels:
    {{- include "agent-operator.labels" . | nindent 4 }}
spec:
  replicas: {{ .Values.operator.replicas }}
  selector:
    matchLabels:
      {{- include "agent-operator.selectorLabels" . | nindent 6 }}
  template:
    metadata:
      labels:
        {{- include "agent-operator.selectorLabels" . | nindent 8 }}
    spec:
      serviceAccountName: {{ include "agent-operator.fullname" . }}
      {{- with .Values.operator.nodeSelector }}
      nodeSelector:
        {{- toYaml . | nindent 8 }}
      {{- end }}
      {{- with .Values.operator.tolerations }}
      tolerations:
        {{- toYaml . | nindent 8 }}
      {{- end }}
      {{- with .Values.operator.affinity }}
      affinity:
        {{- toYaml . | nindent 8 }}
      {{- end }}
      containers:
        - name: manager
          image: "{{ .Values.operator.image.repository }}:{{ .Values.operator.image.tag }}"
          imagePullPolicy: {{ .Values.operator.image.pullPolicy }}
          args:
            - --metrics-bind-address=:8080
            - --health-probe-bind-address=:8081
            - --auto-gomemlimit-ratio={{ .Values.operator.autoGomemlimitRatio }}
          ports:
            - name: metrics
              containerPort: 8080
            - name: probes
              containerPort: 8081
          livenessProbe:
            httpGet:
              path: /healthz
              port: probes
          readinessProbe:
            httpGet:
              path: /readyz
              port: probes
          resources:
            {{- toYaml .Values.operator.resources | nindent 12 }}
```

- [ ] **Step 5: hack/helm-sync.sh(生成 crds/ 与 clusterrole.yaml)**

```bash
#!/usr/bin/env bash
# Sync controller-gen output (config/) into the helm chart: CRDs verbatim,
# ClusterRole rules extracted from config/rbac/role.yaml. Run after
# `make manifests`. CI checks drift with `make helm-sync && git diff --exit-code helm/`.
set -euo pipefail
cd "$(dirname "$0")/.."
CHART=helm/agent-operator

mkdir -p "$CHART/crds" "$CHART/templates/operator"
rm -f "$CHART"/crds/*.yaml
cp config/crd/bases/agent.managed.io_*.yaml "$CHART/crds/"

{
  cat <<'EOF'
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata:
  name: {{ include "agent-operator.fullname" . }}
  labels:
    {{- include "agent-operator.labels" . | nindent 4 }}
EOF
  awk '/^rules:/{f=1} f' config/rbac/role.yaml
} > "$CHART/templates/operator/clusterrole.yaml"

echo "helm chart synced from config/"
```

`chmod +x hack/helm-sync.sh`。

- [ ] **Step 6: Makefile 加目标**

```makefile
.PHONY: helm-sync
helm-sync: ## Sync CRDs and RBAC rules from config/ into the helm chart.
	hack/helm-sync.sh

.PHONY: helm-lint
helm-lint: helm-sync ## Lint and render the helm chart.
	helm lint helm/agent-operator
	helm template agent-operator helm/agent-operator >/dev/null
```

- [ ] **Step 7: 同步 + lint + 渲染断言**

```bash
make helm-sync
helm lint helm/agent-operator
helm template agent-operator helm/agent-operator -n agent-system > /tmp/rendered.yaml
grep -c "^kind: CustomResourceDefinition" /tmp/rendered.yaml   # helm template 不含 crds/,预期 0
ls helm/agent-operator/crds/ | wc -l                            # 预期 7
grep "auto-gomemlimit-ratio=0" /tmp/rendered.yaml               # 预期命中
grep -A2 "kind: ClusterRole" /tmp/rendered.yaml | head -5       # name: agent-operator
```

预期:lint 0 failed;crds 7 个;渲染含 operator  Deployment/SA/ClusterRole/Binding/Service。

- [ ] **Step 8: Commit**

```bash
git add helm/ hack/helm-sync.sh Makefile
git commit -s -m "feat: helm chart for operator with config/ sync (prom-op pattern)"
```

---

### Task 4: toolserver 模板

**Files:**
- Create: `helm/agent-operator/templates/toolserver/{deployment,service,pvc}.yaml`

**Interfaces:**
- Consumes: Task 3 的 values `toolserver.{enabled,namespace,image.*,persistence.{accessMode,size},search.{provider,secretName,configMapName}}`、helpers。
- Produces: 渲染出的 `agent-toolserver` Deployment/Service/PVC(namespace 可覆写);Task 5 e2e 依赖 `toolserver.namespace=default` + RWO 覆写。

- [ ] **Step 1: pvc.yaml**

```yaml
{{- if .Values.toolserver.enabled }}
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: agent-toolserver-workspace
  namespace: {{ .Values.toolserver.namespace | default .Release.Namespace }}
  labels:
    app.kubernetes.io/name: agent-toolserver
    app.kubernetes.io/instance: {{ .Release.Name }}
spec:
  accessModes:
    - {{ .Values.toolserver.persistence.accessMode }}
  resources:
    requests:
      storage: {{ .Values.toolserver.persistence.size }}
{{- end }}
```

- [ ] **Step 2: service.yaml**

```yaml
{{- if .Values.toolserver.enabled }}
apiVersion: v1
kind: Service
metadata:
  name: agent-toolserver
  namespace: {{ .Values.toolserver.namespace | default .Release.Namespace }}
  labels:
    app.kubernetes.io/name: agent-toolserver
    app.kubernetes.io/instance: {{ .Release.Name }}
spec:
  selector:
    app.kubernetes.io/name: agent-toolserver
    app.kubernetes.io/instance: {{ .Release.Name }}
  ports:
    - name: http
      port: 8090
      targetPort: http
{{- end }}
```

- [ ] **Step 3: deployment.yaml**(镜像现有 config/toolserver/deployment.yaml,参数化)

```yaml
{{- if .Values.toolserver.enabled }}
apiVersion: apps/v1
kind: Deployment
metadata:
  name: agent-toolserver
  namespace: {{ .Values.toolserver.namespace | default .Release.Namespace }}
  labels:
    app.kubernetes.io/name: agent-toolserver
    app.kubernetes.io/instance: {{ .Release.Name }}
spec:
  replicas: 1
  selector:
    matchLabels:
      app.kubernetes.io/name: agent-toolserver
      app.kubernetes.io/instance: {{ .Release.Name }}
  template:
    metadata:
      labels:
        app.kubernetes.io/name: agent-toolserver
        app.kubernetes.io/instance: {{ .Release.Name }}
    spec:
      securityContext:
        runAsNonRoot: true
        runAsUser: 65532
        runAsGroup: 65532
        fsGroup: 65532
      containers:
        - name: tool-server
          image: "{{ .Values.toolserver.image.repository }}:{{ .Values.toolserver.image.tag }}"
          imagePullPolicy: {{ .Values.toolserver.image.pullPolicy }}
          args: ["--addr=:8090", "--workspace=/workspace", "--config=/etc/toolserver/config.yaml"]
          ports:
            - name: http
              containerPort: 8090
          env:
            - name: SEARCH_PROVIDER
              value: {{ .Values.toolserver.search.provider | quote }}
            - name: BING_SEARCH_KEY
              valueFrom:
                secretKeyRef:
                  name: {{ .Values.toolserver.search.secretName }}
                  key: token
                  optional: true
            - name: TAVILY_API_KEY
              valueFrom:
                secretKeyRef:
                  name: {{ .Values.toolserver.search.secretName }}
                  key: tavily
                  optional: true
            - name: SEARXNG_URL
              valueFrom:
                configMapKeyRef:
                  name: {{ .Values.toolserver.search.configMapName }}
                  key: searxngUrl
                  optional: true
          livenessProbe:
            httpGet:
              path: /healthz
              port: http
          readinessProbe:
            httpGet:
              path: /healthz
              port: http
          securityContext:
            readOnlyRootFilesystem: true
            allowPrivilegeEscalation: false
            capabilities:
              drop: [ALL]
          resources:
            requests:
              cpu: 100m
              memory: 128Mi
            limits:
              cpu: "1"
              memory: 512Mi
          volumeMounts:
            - name: config
              mountPath: /etc/toolserver
              readOnly: true
            - name: workspace
              mountPath: /workspace
            - name: tmp
              mountPath: /tmp
      volumes:
        - name: config
          configMap:
            name: agent-toolserver-config
            optional: true
        - name: workspace
          persistentVolumeClaim:
            claimName: agent-toolserver-workspace
        - name: tmp
          emptyDir: {}
{{- end }}
```

- [ ] **Step 4: 渲染断言(两个分支)**

```bash
helm lint helm/agent-operator
helm template agent-operator helm/agent-operator -n agent-system \
  --set toolserver.namespace=default --set toolserver.persistence.accessMode=ReadWriteOnce > /tmp/r-on.yaml
grep -c "name: agent-toolserver" /tmp/r-on.yaml        # 预期 >= 3(deployment/service/pvc)
grep "ReadWriteOnce" /tmp/r-on.yaml                     # 预期命中
grep -B1 "namespace: default" /tmp/r-on.yaml | head -6  # toolserver 资源在 default
helm template agent-operator helm/agent-operator --set toolserver.enabled=false > /tmp/r-off.yaml
grep -c "agent-toolserver" /tmp/r-off.yaml              # 预期 0
```

- [ ] **Step 5: Commit**

```bash
git add helm/agent-operator/templates/toolserver
git commit -s -m "feat: helm chart toolserver component (values-gated)"
```

---

### Task 5: e2e 切换 helm + CI 接入 + 本地全量验证

**Files:**
- Modify: `hack/e2e.sh`(kubectl apply -k 行)
- Modify: `.github/workflows/e2e.yaml`(Deploy and run e2e 步骤)
- Modify: `.github/workflows/checks.yaml`(新增 Helm lint 步骤)

**Interfaces:**
- Consumes: Task 3/4 的 chart 与 values;Task 2 的 `bin/setup-envtest`。
- Produces: helm 安装路径的 e2e(本地与 CI 一致)。

- [ ] **Step 1: hack/e2e.sh 替换部署命令**

把 `kubectl apply -k config/kind-e2e` 替换为:

```bash
# Helm install path (mirrors CI). Release name agent-operator keeps resource
# names identical to the kustomize manifests; toolserver stays in default ns
# for the e2e framework; kind's local-path storage needs RWO.
helm install agent-operator ./helm/agent-operator \
  -n agent-system --create-namespace \
  --set toolserver.namespace=default \
  --set toolserver.persistence.accessMode=ReadWriteOnce
```

其余(rollout gates、port-forward、examples、install-agent-sandbox.sh、go test)不变。

- [ ] **Step 2: e2e.yaml 同样替换**

`.github/workflows/e2e.yaml` "Deploy and run e2e" 步骤中 `kubectl apply -k config/kind-e2e` 替换为与 Step 1 相同的 helm install 命令(含注释)。

- [ ] **Step 3: checks.yaml 加 Helm lint + 漂移检查**

在 Lint 步骤前插入:

```yaml
      - name: Helm chart
        run: |
          make helm-sync
          git diff --exit-code helm/
          helm lint helm/agent-operator
          helm template agent-operator helm/agent-operator >/dev/null
```

- [ ] **Step 4: 本地全量 e2e(helm 路径)**

```bash
set -o pipefail
AGENT_SANDBOX_REPO=git@github.com:kubernetes-sigs/agent-sandbox.git GOPROXY=off hack/e2e.sh 2>&1 | tail -80
```

预期:9 个测试全 PASS(含 TestSandboxedTask、TestMCPAdapter),输出 `M2 E2E OK`。镜像若过期先 `make docker-build`。失败则按 systematic-debugging 定位,不得跳过。

- [ ] **Step 5: Commit**

```bash
git add hack/e2e.sh .github/workflows/e2e.yaml .github/workflows/checks.yaml
git commit -s -m "ci: install via helm chart in kind-e2e; helm lint + drift check in checks"
```

---

### Task 6: 推送并确认 CI 双绿

**Files:** 无新改动(验证任务)。

- [ ] **Step 1: 推送**

```bash
git push origin main
```

- [ ] **Step 2: gh 跟踪两个 workflow**

```bash
SHA=$(git rev-parse HEAD)
gh run list --repo e2bgateway/agent-operator --commit $SHA --json databaseId,workflowName,status
# 对每个 run:
gh run watch <id> --repo e2bgateway/agent-operator --exit-status --interval 30
```

预期:checks 与 e2e 均 success。失败则 `gh run view --job <id> --log-failed` 定位,修复后重推。

- [ ] **Step 3: 汇报**

向用户汇报两个 workflow 结论与关键测试(TestSandboxedTask 等)PASS 证据。
