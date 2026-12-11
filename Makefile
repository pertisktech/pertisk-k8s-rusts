
# Default to a user-owned dir so we never overwrite Homebrew's kubectl (usually a symlink in /usr/local/bin).
PREFIX ?= $(HOME)/.local/bin
BINS := kubeadm kube-apiserver kube-controller-manager kube-scheduler kubelet kube-proxy kubectl

.PHONY: build build-debug install test test-coverage create-tag retag clean-tag

# Build all Kubernetes binaries in release mode.
build:
	cargo build --release --workspace --bins
	@echo "Built binaries in target/release/:"
	@ls -lh $(addprefix target/release/,$(BINS))

# Build all Kubernetes binaries in debug mode.
build-debug:
	cargo build --workspace --bins

# Install all release binaries to PREFIX (default: /usr/local/bin).
install: build
	install -d $(PREFIX)
	@for bin in $(BINS); do \
		install -m 0755 target/release/$$bin $(PREFIX)/$$bin; \
	done
	@echo "Installed $(BINS) to $(PREFIX)"

# Run all workspace tests.
test:
	cargo test --workspace

# Run library unit tests with 100% line coverage (see tarpaulin.toml).
test-coverage:
	cargo tarpaulin --config tarpaulin.toml --lib

# Create a new tag.
create-tag:
ifndef TAG
	$(error TAG is not set. Usage: make create-tag TAG=v1.0.0)
endif
	@echo "Creating tag $(TAG)..."
	git tag $(TAG)
	git push origin $(TAG)

# Delete and recreate a tag (force update). Use after amending a release commit.
# Usage: make retag TAG=v1.0.0
retag:
ifndef TAG
	$(error TAG is not set. Usage: make retag TAG=v1.0.0)
endif
	@echo "Recreating tag $(TAG)..."
	@echo "Deleting local tag (if exists)..."
	-git tag -d $(TAG) 2>/dev/null || true
	@echo "Deleting remote tag (if exists)..."
	-git push origin -d $(TAG) 2>/dev/null || true
	@echo "Creating new tag $(TAG)..."
	git tag $(TAG)
	@echo "Pushing tag $(TAG) to origin..."
	git push origin $(TAG)
	@echo "✓ Tag $(TAG) created and pushed successfully"

clean-tag: retag