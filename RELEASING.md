# Releasing

The thirteen published crates share one version, `workspace.package.version` in the root
`Cargo.toml`, and are released together. You make one commit locally; CI publishes, tags
and deploys the docs.

| Published, in the order they are published | Not published (`publish = false`) |
| --- | --- |
| `chanx-protocol`, `chanx-layers`, `chanx-macros`, `chanx`, `chanx-axum`, `chanx-actix`, `chanx-warp`, `chanx-poem`, `chanx-salvo`, `chanx-rocket`, `chanx-hyper`, `chanx-client`, `chanx-codegen` | `chanx-adapter-tests`, `chanx-docs-check`, everything under `examples/` |

## Versions

The major version is `contract * 100 + api`: 201.4.2 is chanx contract 2, API 1
([how versions work](https://chanx.dev/#versions)).

| Change | Version |
| --- | --- |
| `fix`, `perf` | patch |
| `feat`, and a protocol addition older peers ignore safely | minor |
| A breaking change to the Rust API | major: 201 to 202 |
| A protocol change older peers cannot interoperate with | a new contract: 301.0.0, forced |

An adapter also exposes its framework's types, and most frameworks are still 0.x (axum
0.8, warp 0.4, Rocket 0.5). An adapter that moves to a breaking framework release is a
breaking commit (`feat(axum)!: axum 0.9`), and since the crates share one version, a new
major for all thirteen. Gather the framework upgrades that are due into one release
instead of spending a major on each.

A new contract is released by every implementation together ([how](https://chanx.dev/#versions)),
here with `scripts/release.sh 301.0.0`.

## A release

You need [git-cliff](https://git-cliff.org) (`cargo install git-cliff`) and a signing key
for git: the release commit is signed.

```bash
make release-dry      # the version and the changelog section, nothing is changed
make release          # one commit: chore(release): X.Y.Z
git push origin main
```

`make release` runs `scripts/release.sh`, which:

1. Picks the version from the [Conventional Commits](https://www.conventionalcommits.org/)
   since the last `vX.Y.Z` tag: `fix` and `perf` bump the patch, `feat` the minor, a
   breaking commit the major (see [Versions](#versions)). A new contract is never
   computed: force it with `scripts/release.sh 301.0.0`. A major that ends in 00 is
   refused, forced or not.
2. Writes the version to `workspace.package`, to the versions the crates require of each
   other (`[workspace.dependencies]`, and the `chanx` dependency of `chanx-client`, which
   cannot be inherited), to `Cargo.lock`, and, when the major changes, to the install
   snippets of the READMEs and the docs (`chanx = "201"`).
3. Adds the version's section to `CHANGELOG.md`, rendered by git-cliff with `cliff.toml`.
   To write the notes by hand, open the changelog with `## X.Y.Z (unreleased)` before
   releasing: that section is kept and only dated. The section for 0.1.0 is written this
   way.
4. Commits everything as `chore(release): X.Y.Z`. It refuses to run off `main`, with a
   dirty tree, behind `origin/main`, or while a released version is not tagged yet.

After the push, `.github/workflows/release.yml` runs when CI has passed on that commit:

1. `scripts/release.sh --pending` names the version `CHANGELOG.md` opens on when it has
   no tag.
2. `scripts/release.sh --publish` publishes the crates in four waves, the crates of a
   wave side by side: the three base crates, then `chanx`, then the adapters and
   `chanx-client`, then `chanx-codegen`. `cargo publish` returns once a version is in the
   index, so the next wave finds what it requires. Packages are not built again, since
   CI built every one from the same commit. A version crates.io already has is skipped,
   so a failed run can be run again. crates.io limits how fast new crates are created,
   so a release that adds a crate may wait ten minutes per extra crate; new versions of
   existing crates are not slowed this way.
3. The tag `vX.Y.Z` and the GitHub release are created on the commit CI tested, with the
   changelog section as notes.
4. The docs workflow deploys the site.

CI also runs `scripts/release.sh --package` (`make package`) on every push: all thirteen
crates are packaged and each one is built from its package, so a packaging mistake shows
up before a release and not in the middle of one.

### If a release fails halfway

Re-run the failed Release run from the Actions tab. Published crates are skipped and the
tag is created at the end. A version on crates.io cannot be replaced: if a published
crate is broken, `cargo yank` it and release a patch.

## What is in a package

- Each crate has its own `README.md` (shown on crates.io) and a copy of `LICENSE`. They
  are copies and not symlinks, because a symlink is packaged as a small text file from a
  Windows checkout. `scripts/release.sh` refuses to run when a copy differs from the root
  `LICENSE`.
- The Rust examples of the crate READMEs are compiled by `cargo test -p chanx-docs-check`.
- Dev-dependencies on unpublished crates (`chanx-adapter-tests`, `chanx-example-twin`,
  `chanx-axum` in the clients) are declared with a path and no version: cargo removes
  them from the published manifest. Keep it that way. A dev-dependency with a version
  must be a published crate that is earlier in the order.
- A new published crate goes in `CRATES` in `scripts/release.sh`, in dependency order,
  and in the first wave of `WAVES` that comes after everything it requires. The script
  fails when a workspace member is neither in `CRATES` nor `publish = false`, or when the
  two lists differ.

Before the crates exist on crates.io, `cargo package -p chanx` or `cargo publish
--dry-run -p chanx` alone fails: cargo resolves `chanx-layers` and the others against
crates.io. `make package` passes all thirteen to one `cargo package`, which resolves them
against each other.

## One-time setup

### crates.io

1. Sign in to [crates.io](https://crates.io) with the GitHub account that will own the
   crates and verify its email address.
2. Create an API token (Account Settings, API Tokens) with the scopes `publish-new` and
   `publish-update`. After the first release, replace it with one that has only
   `publish-update` and is limited to the crate pattern `chanx*`.
3. Add it to the repository as the Actions secret `CARGO_REGISTRY_TOKEN`.

The first release creates thirteen crates, and crates.io limits how fast an account
creates new ones (a burst of a few, then about one every ten minutes). The publish step
waits ten minutes and tries again when it is refused for that reason, so the first run can
take more than an hour. To avoid the wait, ask help@crates.io to raise the limit, or
publish from your machine over a longer time: `cargo login`, then
`scripts/release.sh --publish` on the release commit after CI has passed. The workflow
then finds every version published and only tags.

After the first release, add the other maintainers as owners of each crate
(`cargo owner --add`).

### Trusted Publishing

crates.io can exchange a GitHub OIDC token for a short-lived publish token
(`rust-lang/crates-io-auth-action`), so no long-lived secret is stored. Two limits keep
this workflow on a token for now:

- A crate's first version cannot be published this way. A trusted publisher is configured
  per crate, in its settings, once it exists.
- crates.io refuses the exchange for runs triggered by `workflow_run` (and
  `pull_request_target`). Release runs on `workflow_run`, so that it publishes only what
  CI has tested.

To move to it later: configure a trusted publisher on each of the thirteen crates
(owner `chanx-dev`, repository `chanx-rs`, the workflow file name), move the publish step
to a workflow with an allowed trigger such as `workflow_dispatch` or a tag push, give its
job `id-token: write`, and pass the token output of the auth action as
`CARGO_REGISTRY_TOKEN`.

### The docs site

The site is `docs/` (VitePress), deployed to GitHub Pages at <https://rs.chanx.dev> by
`.github/workflows/docs.yml`: after each release, or by hand from the Actions tab for a
docs-only fix. `docs/public/CNAME` holds the domain.

1. Make the repository public (Settings, General). GitHub Pages on a private repository
   needs a paid plan, and the README badges and the edit links of the site expect a
   public one.
2. Settings, Pages: set the source to "GitHub Actions".
3. DNS: a `CNAME` record for `rs.chanx.dev` pointing to `chanx-dev.github.io`.
4. Settings, Pages: set the custom domain to `rs.chanx.dev`, wait for the check, then
   turn on "Enforce HTTPS".
5. Run the Docs workflow once by hand. The `github-pages` environment it deploys to is
   created on the first run; if it restricts branches, allow `main`.

To work on the site: `make docs-dev` serves it, `make docs` builds it as CI does. Dead
links fail the build.
