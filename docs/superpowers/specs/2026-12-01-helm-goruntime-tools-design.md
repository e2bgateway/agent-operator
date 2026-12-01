# 设计:helm chart + goruntime 移植 + tools.go 工具集

日期:2026-12-01
状态:已批准(方案 A)
参考:prometheus-operator(本地 checkout `/Users/dongjiang/Documents/go/src/github.com/prometheus-operator/prometheus-operator`)

## 背景与目标

学习 prom-op 的三项工程实践并引入本 operator:

1. **helm chart**:prom-op 迁移前的 chart 结构(`helm/prometheus-operator/`:Chart.yaml、values.yaml、`_helpers.tpl`、deployment/RBAC/serviceaccount 模板、NOTES.txt)。其 CRD 用 pre-install job 安装属旧实践,本设计改用现代 `crds/` 目录。
2. **internal/goruntime**:单文件 `SetMemLimit(logger, ratio)`,用 `KimMachineGun/automemlimit` 按 cgroup 内存限制自动设置 GOMEMLIMIT,降低 OOM 风险。prom-op 通过 `--auto-gomemlimit-ratio` flag 接入,默认 0.0(禁用)。
3. **scripts/tools.go**:`//go:build tools` + blank import 把构建工具版本锁进 go.mod(go issue #25922 模式),Makefile 用模块内 `go install` 替代 `pkg@version`。

已确认的需求决策:
- chart 范围:**operator + toolserver 单 chart**,toolserver 用 values 开关。
- CRD 策略:**`crds/` 目录**(install 时安装,upgrade 不更新,README 说明手动升级)。
- CI:**checks 加 helm lint/template;kind-e2e 改用 helm install**;kustomize 保留供开发。
- chart 与 config/ 同步:**方案 A,`make helm-sync`**,单一事实来源。

## ① Helm chart:`helm/agent-operator/`

```
helm/agent-operator/
├── Chart.yaml            # apiVersion v2, name agent-operator, version 0.1.0
├── values.yaml
├── README.md             # 安装/升级说明,CRD 手动升级方式
├── crds/                 # 7 个自有 CRD,由 make helm-sync 从 config/crd/bases/ 复制
└── templates/
    ├── _helpers.tpl      # name/fullname/labels/selectorLabels 标准 helpers
    ├── NOTES.txt
    ├── operator/
    │   ├── deployment.yaml
    │   ├── serviceaccount.yaml
    │   ├── clusterrole.yaml        # rules 由 helm-sync 从 config/rbac/role.yaml 注入
    │   ├── clusterrolebinding.yaml
    │   └── service.yaml            # metrics 8080
    └── toolserver/                 # toolserver.enabled 开关,默认 true
        ├── deployment.yaml
        ├── service.yaml
        └── pvc.yaml
```

要点:
- **sandbox 外部 CRD 不进 chart**:`crds/` 无法按 values 开关,且属上游;继续由 `hack/install-agent-sandbox.sh` 安装(e2e 已验证)。
- operator values:`image.{repository,tag,pullPolicy}`、`resources`、`securityContext`、`nodeSelector/tolerations/affinity`、`autoGomemlimitRatio`(默认 0.0,映射 `--auto-gomemlimit-ratio`)、metrics/probe 端口沿用 8080/8081。
- toolserver values:`enabled`、`image.*`、`namespace`(可覆写,默认 `.Release.Namespace`;e2e 设为 `default` 以最小化测试改动)、`persistence.{accessMode,size}`(kind 用 RWO)、search env 沿用现有 `web-search-key` secret / `toolserver-search` configmap 的 optional 引用。
- 命名空间:chart 不创建 namespace,安装用 `-n agent-system --create-namespace`;operator 组件落在 `.Release.Namespace`。
- RBAC:ClusterRole rules 不手写,`helm-sync` 从 controller-gen 产物 `config/rbac/role.yaml` 提取 rules 生成 `templates/operator/clusterrole.yaml` 的 rules 块(模板元数据 + 注入 rules)。
- `make helm-sync`:复制 CRD + 生成 clusterrole;`make helm-check`(或 CI diff)验证 chart 内副本与 config/ 一致,防漂移。

## ② goruntime:`internal/goruntime/memory.go`

- 移植 prom-op `SetMemLimit`,保留 Apache-2.0 头与来源注释;logger 签名适配本 repo 惯用的 `logr.Logger`(prom-op 用 slog)。
- 行为与 prom-op 一致:ratio ≤ 0 直接返回(禁用);ratio ≥ 1 钳制为 1;`memlimit.Set(WithRatio, WithProvider(ApplyFallback(FromCgroup, FromSystem)))`;失败打 Warn,成功打 Info(当前 GOMEMLIMIT)。
- 依赖:`github.com/KimMachineGun/automemlimit v1.0.2`。
- `cmd/operator/main.go`:新增 `--auto-gomemlimit-ratio` float flag,默认 0.0,flag 解析与 logger 初始化后调用 `goruntime.SetMemLimit(ctrl.Log, ratio)`。
- 单测:ratio 钳制(≤0 不设置、≥1 取 1、正常值设置成功)。

## ③ 工具集:`scripts/tools.go`

- `//go:build tools`,blank import(按需裁剪,不引入 jsonnet/mdox/promtool 等):
  - `sigs.k8s.io/controller-tools/cmd/controller-gen`
  - `sigs.k8s.io/controller-runtime/tools/setup-envtest`
  - `github.com/golangci/golangci-lint/v2/cmd/golangci-lint`
  - `k8s.io/code-generator/cmd/{client-gen,lister-gen,informer-gen,applyconfiguration-gen}`
- Makefile:工具安装改为 `GOBIN=$(TOOLS_BIN_DIR) go install <pkg>`(无 @version,版本由 go.mod 决定);删除对应 `*_VERSION` 变量;`golangci-kube-api-linter` 保留 `golangci-lint custom` 构建。
- `go mod tidy` 后工具依赖进入 go.mod;`make generate`、`make lint`、`make check-api` 必须全绿。
- checks.yaml envtest 步骤改用 Makefile 装好的 `bin/setup-envtest`(保留现有 `use 1.37.x` 与测试包列表),不再 `go install @latest`。

## ④ CI 接入

- **checks.yaml**:新增步骤 `helm lint helm/agent-operator` + `helm template`(ubuntu-latest 自带 helm)。
- **e2e.yaml + hack/e2e.sh**:`kubectl apply -k config/kind-e2e` 替换为
  `helm install agent-operator ./helm/agent-operator -n agent-system --create-namespace --set operator.image.repository=agent-operator --set operator.image.tag=dev --set operator.image.pullPolicy=IfNotPresent --set toolserver.image... --set toolserver.namespace=default --set toolserver.persistence.accessMode=ReadWriteOnce`(具体 values 键以实现为准)。
  其余步骤(rollout gate、examples、install-agent-sandbox.sh、port-forward、go test)不变。
- `config/kind-e2e` overlay 保留供开发,不再被 CI 引用。

## 错误处理与边界

- helm-sync 产物漂移:CI diff 检查失败即报错,提示跑 `make helm-sync`。
- CRD 升级:helm 不管理 crds/ 升级,README 给出 `kubectl apply -f config/crd/bases/` 指引。
- automemlimit 在无 cgroup 环境(本地 mac)回退 FromSystem,失败仅 Warn 不阻塞启动。
- toolserver.enabled=false 时不渲染任何 toolserver 资源;operator 不依赖 toolserver 启动。

## 验证

1. `helm lint` + `helm template` 渲染检查(含 toolserver.enabled=false 分支)。
2. 本地完整 `hack/e2e.sh`(helm 安装路径)9 测试全 PASS。
3. goruntime 单测 + `go test ./pkg/... ./internal/...`。
4. tools.go 迁移后 `make generate manifests lint check-api` 全绿,`git diff` 无生成物漂移。
5. 推送后 checks + e2e 两个 workflow 在 CI 转绿(gh 跟踪)。
