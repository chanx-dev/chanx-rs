.PHONY: docs docs-dev package release release-dry

docs:
	@cd docs && pnpm install --frozen-lockfile && pnpm build

docs-dev:
	@cd docs && pnpm install && pnpm dev

# The thirteen packages, built as crates.io would receive them.
package:
	@scripts/release.sh --package

# One version for every crate, bumped from the conventional commits since the last tag.
release:
	@scripts/release.sh

release-dry:
	@scripts/release.sh --dry-run
