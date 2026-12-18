SHELL=/usr/bin/env bash -o pipefail

GOOS?=$(shell go env GOOS)
GOARCH?=$(shell go env GOARCH)

CONTAINER_CLI ?= docker

GO_PKG=github.com/e2bgateway/agent-operator
VERSION?=$(shell cat VERSION | tr -d " \t\n\r")

APIS_DIR = pkg/apis
CRD_DIR  = config/crd/bases
RBAC_DIR = config/rbac

ROOT_DIR ?= $(shell pwd)
# Deviation from prometheus-operator (which uses tmp/bin): bin/ is already
# gitignored and referenced by .custom-gcl.yml (destination: ./bin) and the
# check-api recipe, so tools keep living in $(CURDIR)/bin.
TOOLS_BIN_DIR ?= $(CURDIR)/bin
export PATH := $(TOOLS_BIN_DIR):$(PATH)

# Tool versions are pinned in the standalone scripts/ module (scripts/go.mod
# via scripts/tools.go, prom-op pattern); `go install` without @version runs
# from scripts/ so tool deps stay out of the main module. TOOLS_BIN_DIR is
# absolute, so the cd does not affect the install destination.
CONTROLLER_GEN := $(TOOLS_BIN_DIR)/controller-gen
SETUP_ENVTEST := $(TOOLS_BIN_DIR)/setup-envtest
GOLANGCI_LINT := $(TOOLS_BIN_DIR)/golangci-lint
GOLANGCI_KAL := $(TOOLS_BIN_DIR)/golangci-kube-api-linter

# Go module proxy used inside docker builds; override on normal networks,
# e.g. make docker-build GOPROXY=https://proxy.golang.org,direct
GOPROXY ?= https://goproxy.cn,direct

# Kubernetes version used by envtest (fallback to interactive install if the
# requested version is not available locally).
ENVTEST_K8S_VERSION ?= 1.33.x

.PHONY: all
all: build

.PHONY: help
help: ## Display this help.
	@awk 'BEGIN { FS = ":.*##"; printf "\nUsage:\n  make \033[36m<target>\033[0m\n\n"} /^[a-zA-Z_0-9-]+:.*##/ { printf "  \033[36m%-25s\033[0m %s\n", $$1, $$2 } /^##@/ { printf "\n\033[1m%s\033[0m\n", substr($$0, 5) } ' $(MAKEFILE_LIST)

##############
##@ Building
##############

.PHONY: build
build: generate manifests ## Build all packages.
	go build ./...

.PHONY: image-build
image-build: ## Build all container images (operator, mock-runtime, toolserver, event-api, harness).
	$(CONTAINER_CLI) build --build-arg GOPROXY=$(GOPROXY) -t agent-operator:dev .
	$(CONTAINER_CLI) build --build-arg GOPROXY=$(GOPROXY) -f examples/legacy-http-agent/runtime/Dockerfile -t mock-runtime:dev .
	$(CONTAINER_CLI) build --build-arg GOPROXY=$(GOPROXY) -f Dockerfile.toolserver -t agent-toolserver:dev .
	$(CONTAINER_CLI) build --build-arg GOPROXY=$(GOPROXY) -f Dockerfile.eventapi -t agent-event-api:dev .
	$(CONTAINER_CLI) build --build-arg GOPROXY=$(GOPROXY) -f Dockerfile.harness -t agent-harness:dev .

.PHONY: docker-build
docker-build: image-build ## Alias for image-build (kept for existing workflows).

################
##@ Generating
################

.PHONY: generate
generate: $(CONTROLLER_GEN) ## Generate DeepCopy code and typed client libraries (prom-op k8s-gen pattern).
	cd $(APIS_DIR) && $(CONTROLLER_GEN) object:headerFile=../../hack/boilerplate.go.txt paths=./...
	$(MAKE) client

K8S_GEN_BINARIES := client-gen lister-gen informer-gen applyconfiguration-gen
K8S_GEN_BINS := $(addprefix $(TOOLS_BIN_DIR)/,$(K8S_GEN_BINARIES))
K8S_GEN_ARGS := --go-header-file $(ROOT_DIR)/hack/boilerplate.go.txt --v=1 --logtostderr

$(K8S_GEN_BINS): $(TOOLS_BIN_DIR)/%:
	cd scripts && GOBIN=$(TOOLS_BIN_DIR) go install k8s.io/code-generator/cmd/$*

.PHONY: client
client: $(K8S_GEN_BINS) ## Generate typed clientset, informers, listers, applyconfigurations (prom-op pkg/client pattern).
	rm -rf pkg/client/versioned pkg/client/informers pkg/client/listers pkg/client/applyconfiguration
	$(TOOLS_BIN_DIR)/applyconfiguration-gen $(K8S_GEN_ARGS) \
		--output-pkg $(GO_PKG)/pkg/client/applyconfiguration \
		--output-dir pkg/client/applyconfiguration \
		$(GO_PKG)/pkg/apis/agent/v1alpha1
	$(TOOLS_BIN_DIR)/client-gen $(K8S_GEN_ARGS) \
		--apply-configuration-package $(GO_PKG)/pkg/client/applyconfiguration \
		--input-base $(GO_PKG)/pkg/apis \
		--clientset-name versioned \
		--output-pkg $(GO_PKG)/pkg/client \
		--output-dir pkg/client \
		--input agent/v1alpha1
	$(TOOLS_BIN_DIR)/lister-gen $(K8S_GEN_ARGS) \
		--output-pkg $(GO_PKG)/pkg/client/listers \
		--output-dir pkg/client/listers \
		$(GO_PKG)/pkg/apis/agent/v1alpha1
	$(TOOLS_BIN_DIR)/informer-gen $(K8S_GEN_ARGS) \
		--versioned-clientset-package $(GO_PKG)/pkg/client/versioned \
		--listers-package $(GO_PKG)/pkg/client/listers \
		--output-pkg $(GO_PKG)/pkg/client/informers \
		--output-dir pkg/client/informers \
		$(GO_PKG)/pkg/apis/agent/v1alpha1

.PHONY: manifests
manifests: $(CONTROLLER_GEN) ## Generate CRDs and RBAC manifests.
	cd $(APIS_DIR) && $(CONTROLLER_GEN) crd paths=./... output:crd:artifacts:config=../../$(CRD_DIR)
	$(CONTROLLER_GEN) rbac:roleName=agent-operator paths=./pkg/... output:rbac:artifacts:config=$(RBAC_DIR)

.PHONY: docs
docs: manifests ## Generate API reference documentation.
	go run ./cmd/apidoc-gen

.PHONY: bundle
bundle: manifests ## Generate the deployment bundle.
	scripts/generate-bundle.sh

##########
##@ Helm
##########

.PHONY: helm-sync
helm-sync: ## Sync CRDs/RBAC from config/ into the helm chart and regenerate bundle.yaml.
	hack/helm-sync.sh
	# Bundle drift guard: regenerating here lets the acceptance drift check
	# (git diff --exit-code helm/ bundle.yaml) catch a stale kustomize bundle,
	# e.g. a new CRD missing from config/crd/bases/kustomization.yaml.
	scripts/generate-bundle.sh

.PHONY: helm-lint
helm-lint: helm-sync ## Lint and render the helm chart.
	helm lint helm/agent-operator
	helm template agent-operator helm/agent-operator >/dev/null

##############
##@ Checking
##############

.PHONY: fmt
fmt: ## Run gofmt against code.
	gofmt -w .

.PHONY: vet
vet: ## Run go vet against code.
	go vet ./...

.PHONY: lint
lint: $(GOLANGCI_LINT) ## Run golangci-lint checks.
	$(GOLANGCI_LINT) run ./...

.PHONY: check-api
check-api: $(GOLANGCI_KAL) ## Run golangci-kube-api-linter checks on API types.
	cd pkg/apis && ../../bin/golangci-kube-api-linter run -c ../../.golangci-kal.yml ./...

.PHONY: fix-api
fix-api: $(GOLANGCI_KAL) ## Run golangci-kube-api-linter to fix issues on API types.
	cd pkg/apis && ../../bin/golangci-kube-api-linter run -c ../../.golangci-kal.yml --fix ./...

.PHONY: check
check: lint check-api ## Run all checks.

###########
##@ Testing
###########

.PHONY: test
test: test-unit ## Run unit tests with coverage.

.PHONY: test-unit
test-unit: generate manifests ## Run unit tests with coverage.
	go test ./pkg/... ./internal/... -coverprofile cover.out
	cd pkg/sdk && go test ./... -coverprofile cover-sdk.out
	go test ./examples/common/query-cli/...

.PHONY: test-envtest
test-envtest: generate manifests $(SETUP_ENVTEST) ## Run envtest integration tests.
	$(SETUP_ENVTEST) use $(ENVTEST_K8S_VERSION) || $(SETUP_ENVTEST) use -i $(ENVTEST_K8S_VERSION)
	KUBEBUILDER_ASSETS=$$($(SETUP_ENVTEST) use -i $(ENVTEST_K8S_VERSION) -p path) go test ./pkg/agent/... ./pkg/tool/... ./pkg/task/... ./pkg/governance/... ./pkg/apiscompat/... ./pkg/environment/... ./pkg/eventapi/... ./pkg/agentruntime/... ./pkg/harnessctrl/... -count=1

.PHONY: envtest
envtest: test-envtest ## Alias for test-envtest (kept for existing workflows).

.PHONY: kind-smoke
kind-smoke: image-build ## Run the kind smoke test.
	hack/kind-smoke.sh

.PHONY: e2e
e2e: image-build ## Run end-to-end tests on a kind cluster.
	hack/e2e.sh

############
# Binaries #
############

$(TOOLS_BIN_DIR): ## Create tools binary directory.
	mkdir -p $(TOOLS_BIN_DIR)

$(CONTROLLER_GEN): | $(TOOLS_BIN_DIR)
	cd scripts && GOBIN=$(TOOLS_BIN_DIR) go install sigs.k8s.io/controller-tools/cmd/controller-gen

$(SETUP_ENVTEST): | $(TOOLS_BIN_DIR)
	cd scripts && GOBIN=$(TOOLS_BIN_DIR) go install sigs.k8s.io/controller-runtime/tools/setup-envtest

$(GOLANGCI_LINT): | $(TOOLS_BIN_DIR)
	cd scripts && GOBIN=$(TOOLS_BIN_DIR) go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint

$(GOLANGCI_KAL): $(GOLANGCI_LINT)
	# `custom` reads .custom-gcl.yml from the working directory (no -c flag in v2).
	$(GOLANGCI_LINT) custom
