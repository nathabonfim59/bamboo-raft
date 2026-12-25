# bamboo-raft build entry points. Heavy runs (full test suite, race, QEMU
# tests) go to a throwaway VM: `bbraft run --push . -- make check`.
GO      ?= go
VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
LDFLAGS := -X github.com/nathabonfim59/bamboo-raft/internal/version.Version=$(VERSION)
CMDS    := bbraft bbraft-server bbraft-node bbraft-guest

.PHONY: all configure build test race memhelper-plain lint fmt fmt-check tidy-check proto proto-check images-check check clean

all: check build

# Installs every development tool and dependency, pinned: Go and protoc from
# mise.toml, Ansible, the aws CLI and its SSM plugin from
# infra/ansible/mise.toml, the Ansible collections and the Go modules. Needs
# only mise, no sudo. Safe to run again.
MISE ?= mise
configure:
	@command -v $(MISE) >/dev/null || { echo "install mise first: https://mise.jdx.dev"; exit 1; }
	$(MISE) trust --yes .
	$(MISE) install --yes
	cd infra/ansible && $(MISE) trust --yes . && $(MISE) install --yes && \
		$(MISE) exec -- ansible-galaxy collection install -r requirements.yml
	$(MISE) exec -- go mod download

# Builds every command that exists so far into bin/.
build:
	@for c in $(CMDS); do if [ -d cmd/$$c ]; then \
		echo "go build $$c"; CGO_ENABLED=0 $(GO) build -ldflags '$(LDFLAGS)' -o bin/$$c ./cmd/$$c || exit 1; fi; done

test:
	$(GO) test ./...

race:
	$(GO) test -race -timeout 20m ./...

# A race build without CAP_IPC_LOCK skips the real hardened round trip: after
# mlockall(MCL_FUTURE), the race runtime's own mappings can exceed the memlock
# limit. Keep the package's plain run in every full check so that path is covered.
memhelper-plain:
	$(GO) test -timeout 20m ./internal/node/memhelper

lint:
	$(GO) vet ./...
	$(GO) tool staticcheck ./...

# Only the repository's own Go files: agent worktrees live under .tty59/, and
# images/.cache and images/out hold built guest trees (Go stdlib included).
# find, not git ls-files: test VMs get git archives without .git.
GOFILES = $(shell find . \( -path ./.tty59 -o -path ./.git -o -path ./.cache -o -path ./node_modules -o -path ./images/.cache -o -path ./images/out \) -prune -o -name '*.go' -print)
GOFMT ?= $(shell $(GO) env GOROOT)/bin/gofmt

fmt:
	"$(GOFMT)" -w $(GOFILES)

fmt-check:
	@out="$$("$(GOFMT)" -l $(GOFILES))" || exit $$?; if [ -n "$$out" ]; then echo "gofmt needed:"; echo "$$out"; exit 1; fi

tidy-check:
	$(GO) mod tidy -diff

# Generated code is committed, so building needs no protoc. Regenerate with
# `make proto` (protoc from mise.toml, plugins from go.mod tools).
PROTOS = $(shell find proto -name '*.proto')
proto:
	PATH="$$PWD/bin/tools:$$PATH" sh -c '$(GO) build -o bin/tools/ google.golang.org/protobuf/cmd/protoc-gen-go google.golang.org/grpc/cmd/protoc-gen-go-grpc && \
	protoc -I proto --go_out=. --go_opt=module=github.com/nathabonfim59/bamboo-raft \
		--go-grpc_out=. --go-grpc_opt=module=github.com/nathabonfim59/bamboo-raft $(PROTOS)'

# The guest image scripts' own checks: no KVM, image build or network. Its
# mkosi-config-check skips without the cached pinned mkosi; the smoke client
# vet/test skips without the guest stubs.
images-check:
	$(MAKE) -C images check

# What CI and every milestone review run.
check: fmt-check tidy-check lint race memhelper-plain images-check

clean:
	rm -rf bin
