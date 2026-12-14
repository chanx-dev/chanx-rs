#!/usr/bin/env bash
# Version the published crates, all on one version; CI publishes and tags them once main
# is green:
#
#   scripts/release.sh              # the version from the commits since the last tag
#   scripts/release.sh --dry-run    # print the version and its changelog, change nothing
#   scripts/release.sh 301.0.0      # force the version
#   scripts/release.sh --pending    # the released version not tagged yet
#   scripts/release.sh --notes TAG  # print the release notes of a tag
#   scripts/release.sh --package    # build the packages as crates.io would receive them
#   scripts/release.sh --publish    # publish what crates.io lacks, wave by wave in dependency order
#
# The major is contract * 100 + api (https://chanx.dev/#versions). fix and perf commits
# bump the patch, feat the minor, a breaking commit the major (the minor while the major
# is 0). A new contract is forced, as 301.0.0; a major that ends in 00 is refused.
#
# The version is written to the workspace, to the versions the crates require of each
# other and to the install snippets of the docs. CHANGELOG.md gets the section git-cliff
# renders from the commits, unless it already opens on "## X.Y.Z (unreleased)": a section
# written by hand is kept and only dated. One signed "chore(release): X.Y.Z" commit
# carries it all. Nothing is published or tagged here: crates.io keeps a version for
# good, so release.yml does both once CI passes on that commit.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

# In dependency order: a crate is published after everything it requires.
CRATES=(
	chanx-protocol chanx-layers chanx-macros chanx
	chanx-axum chanx-actix chanx-warp chanx-poem chanx-salvo chanx-rocket chanx-hyper
	chanx-client chanx-codegen
)

# The same crates in waves: each wave needs only the waves before it, so its crates are
# published side by side.
WAVES=(
	"chanx-protocol chanx-layers chanx-macros"
	"chanx"
	"chanx-axum chanx-actix chanx-warp chanx-poem chanx-salvo chanx-rocket chanx-hyper chanx-client"
	"chanx-codegen"
)

die() {
	echo "$*" >&2
	exit 1
}

current_version() {
	sed -n '/^\[workspace\.package\]/,/^\[workspace\.dependencies\]/s/^version = "\(.*\)"/\1/p' Cargo.toml
}

last_tag() { git describe --tags --abbrev=0 --match 'v[0-9]*' HEAD 2>/dev/null || true; }

# What a Cargo.toml asks for to get this version: "0.1" for 0.1.4, "201" for 201.3.1.
requirement() {
	local major minor patch
	IFS=. read -r major minor patch <<<"$1"
	[ "$major" = 0 ] && echo "0.$minor" || echo "$major"
}

# CRATES is every workspace member that is not publish = false, each with the licence.
check_crates() {
	local manifest name crate
	for manifest in crates/*/Cargo.toml examples/*/Cargo.toml; do
		grep -q '^publish = false' "$manifest" && continue
		name="$(sed -n 's/^name = "\(.*\)"/\1/p' "$manifest" | head -1)"
		[[ " ${CRATES[*]} " == *" $name "* ]] ||
			die "$name is published but not in CRATES of scripts/release.sh (or lacks publish = false)"
	done
	for crate in "${CRATES[@]}"; do
		cmp -s LICENSE "crates/$crate/LICENSE" || die "crates/$crate/LICENSE differs from LICENSE"
		[ -f "crates/$crate/README.md" ] || die "crates/$crate/README.md is missing"
	done
}

next_version() {
	local last="$1" commits major minor patch
	if [ -z "$last" ]; then
		current_version
		return
	fi
	commits="$(git log "$last..HEAD" --format='%s%n%b')"
	IFS=. read -r major minor patch <<<"${last#v}"
	if grep -qE '^[a-z]+(\([^)]*\))?!:|^BREAKING CHANGE' <<<"$commits"; then
		[ "$major" = 0 ] && echo "0.$((minor + 1)).0" || echo "$((major + 1)).0.0"
	elif grep -qE '^feat(\([^)]*\))?:' <<<"$commits"; then
		echo "$major.$((minor + 1)).0"
	elif grep -qE '^(fix|perf)(\([^)]*\))?:' <<<"$commits"; then
		echo "$major.$minor.$((patch + 1))"
	fi
}

# api runs from 1 to 99, so no major ends in 00.
check_major() {
	local major="${1%%.*}"
	[ "$major" = 0 ] || [ $((major % 100)) != 0 ] ||
		die "$1: the major is contract * 100 + api and api starts at 1, so it cannot end in 00;" \
			"a new contract is forced as $((major + 1)).0.0, once every implementation supports it"
}

# The body of a version's section of CHANGELOG.md.
notes() {
	awk -v head="## $1 " '
		/^## / { on = index($0, head) == 1; next }
		on { body = body $0 "\n" }
		END { gsub(/^\n+|\n+$/, "", body); print body }' CHANGELOG.md
}

handwritten() { grep -q "^## $1 (unreleased)" CHANGELOG.md; }

# The section of the version being released, heading included.
section() {
	local last="$1" next="$2" range
	if handwritten "$next"; then
		printf '## %s (%s)\n\n%s\n' "$next" "$(date +%Y-%m-%d)" "$(notes "$next")"
		return
	fi
	# A lone commit id is the range from the first commit.
	range="$(git rev-parse HEAD)"
	[ -n "$last" ] && range="$last..$range"
	git cliff "$range" --tag "v$next" --strip header 2>/dev/null
}

# The version at the top of CHANGELOG.md, when it is dated and has no tag yet.
pending() {
	local version
	version="$(grep -m1 '^## ' CHANGELOG.md | sed -nE 's/^## ([0-9]+\.[0-9]+\.[0-9]+) \([0-9]{4}-.*/\1/p')"
	[ -z "$version" ] || git rev-parse -q --verify "refs/tags/v$version" >/dev/null || echo "v$version"
}

set_version() {
	local old="${1//./\\.}" new="$2" old_req new_req manifest page
	sed -i.bak "/^\[workspace\.package\]/,/^\[workspace\.dependencies\]/s/^version = \"$old\"/version = \"$new\"/" Cargo.toml
	# What the crates require of each other: the workspace dependencies, and the few
	# dependencies a crate cannot inherit.
	for manifest in Cargo.toml crates/*/Cargo.toml; do
		sed -i.bak "/^chanx[a-z-]* = {.*path = /s/version = \"$old\"/version = \"$new\"/" "$manifest"
		rm "$manifest.bak"
	done
	old_req="$(requirement "$1")" new_req="$(requirement "$new")"
	if [ "$old_req" != "$new_req" ]; then
		# The install snippets: chanx = "0.1" and chanx = { version = "0.1", ... }.
		while IFS= read -r page; do
			sed -E -i.bak "s/(chanx[a-z-]* = (\{ version = )?\")${old_req//./\\.}\"/\1$new_req\"/g" "$page"
			rm "$page.bak"
		done < <(find README.md crates/*/README.md docs -name '*.md' -not -path '*/node_modules/*')
	fi
	cargo update --workspace --quiet
}

# 0 when the version is in the crates.io index, 1 when it is not.
published() {
	local crate="$1" version="$2" body status
	body="$(mktemp)"
	status="$(curl -sS -o "$body" -w '%{http_code}' "https://index.crates.io/${crate:0:2}/${crate:2:2}/$crate")"
	case "$status" in
	200) grep -q "\"vers\":\"$version\"" "$body" ;;
	404) return 1 ;;
	*) die "crates.io index answered $status for $crate" ;;
	esac
}

# One crate, retried while crates.io limits how fast new crates are created, which only the
# first release hits. Not verified again: CI built every package from this commit before
# the release ran. Its output is prefixed with the crate, since a wave runs side by side.
publish_crate() {
	local crate="$1" version="$2" log attempt=1
	if published "$crate" "$version"; then
		echo "$crate $version is already on crates.io"
		return 0
	fi
	log="$(mktemp)"
	until cargo publish --no-verify -p "$crate" >"$log" 2>&1; do
		sed "s/^/[$crate] /" "$log"
		grep -qiE 'too many|429' "$log" && [ "$attempt" -lt 12 ] || return 1
		echo "[$crate] rate limited by crates.io, trying again in 10 minutes"
		sleep 600
		attempt=$((attempt + 1))
	done
	sed "s/^/[$crate] /" "$log"
}

# Wave by wave: cargo returns once a version is in the index, so when a wave is done the
# next one finds what it requires. A re-run skips what a failed run already published.
publish() {
	local version wave crate pids failed
	version="$(current_version)"
	check_crates
	[ "$(echo "${WAVES[*]}" | tr ' ' '\n' | sort)" = "$(printf '%s\n' "${CRATES[@]}" | sort)" ] ||
		die "WAVES and CRATES in scripts/release.sh list different crates"
	for wave in "${WAVES[@]}"; do
		pids=()
		for crate in $wave; do
			publish_crate "$crate" "$version" &
			pids+=("$!")
		done
		failed=0
		for pid in "${pids[@]}"; do wait "$pid" || failed=1; done
		[ "$failed" = 0 ] || die "publishing failed in the wave: $wave"
	done
}

case "${1:-}" in
--pending)
	pending
	exit 0
	;;
--notes)
	tag="${2:?usage: release.sh --notes TAG}"
	notes "${tag#v}"
	exit 0
	;;
--package)
	shift
	check_crates
	# Together, so a crate is verified against the packages of the others and not
	# against crates.io, where they may not be yet.
	flags=()
	for crate in "${CRATES[@]}"; do flags+=(-p "$crate"); done
	cargo package "${flags[@]}" "$@"
	exit 0
	;;
--publish)
	publish
	exit 0
	;;
esac

DRY=false
FORCED=""
for arg in "$@"; do
	case "$arg" in
	--dry-run) DRY=true ;;
	[0-9]*.[0-9]*.[0-9]*) FORCED="${arg#v}" ;;
	*) echo "unknown argument: $arg" >&2 && exit 2 ;;
	esac
done

PENDING="$(pending)"
[ -z "$PENDING" ] || die "$PENDING is not tagged yet, push main and let release.yml publish it first"

check_crates
LAST="$(last_tag)"
CURRENT="$(current_version)"
NEXT="${FORCED:-$(next_version "$LAST")}"
[ -n "$NEXT" ] || die "nothing to release: no feat, fix, perf or breaking commits since $LAST"
check_major "$NEXT"
[ "v$NEXT" != "$LAST" ] || die "v$NEXT is already released"
handwritten "$NEXT" || command -v git-cliff >/dev/null || die "git-cliff is not installed: cargo install git-cliff"

if $DRY; then
	printf 'version    %s -> v%s\n' "${LAST:-none}" "$NEXT"
	printf 'workspace  %s -> %s\n' "$CURRENT" "$NEXT"
	if handwritten "$NEXT"; then
		echo "changelog  the section written by hand, dated"
	else
		echo "changelog  rendered by git-cliff from ${LAST:-the first commit}..HEAD"
	fi
	printf 'crates     %s\n\n' "${CRATES[*]}"
	section "$LAST" "$NEXT"
	exit 0
fi

[ -z "$(git status --porcelain)" ] || die "working tree not clean"
[ "$(git rev-parse --abbrev-ref HEAD)" = main ] || die "not on main"
git fetch -q origin main
git merge-base --is-ancestor origin/main HEAD || die "main is behind origin/main"

SECTION="$(section "$LAST" "$NEXT")"
REST="$(awk -v skip="## $NEXT (unreleased)" '/^## / { on = index($0, skip) != 1 } on' CHANGELOG.md)"
printf '# Changelog\n\n%s\n' "$SECTION${REST:+$'\n\n'$REST}" >CHANGELOG.md

[ "$CURRENT" = "$NEXT" ] || set_version "$CURRENT" "$NEXT"

git add -A
git commit -S -m "chore(release): $NEXT"
echo "committed chore(release): $NEXT"
echo "push main; release.yml publishes and tags it once CI passes"
