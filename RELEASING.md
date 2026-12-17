# Releasing

All crates in `crates/` share one version (`workspace.package.version` in the root
`Cargo.toml`) and are released together to [crates.io](https://crates.io).
`.github/workflows/release.yml` publishes them when a `v*` tag is pushed;
`scripts/publish.py` does the work and can also be run locally.

Until the API settles, releases are previews: `0.1.0-preview.1`, `0.1.0-preview.2`, … with
tags `v0.1.0-preview.1` and so on. Cargo only picks a pre-release when it is named
explicitly, so users write `supersocket = "0.1.0-preview.1"`.

## Steps

1. Raise the version in the root `Cargo.toml`: `workspace.package.version` and the
   `version = "…"` of every `supersocket-*` entry under `[workspace.dependencies]`.
2. In `CHANGELOG.md`, rename `[Unreleased]` to the new version with the date, and start an
   empty `[Unreleased]` section above it.
3. Check that every crate packages and builds on its own, as CI does:

   ```sh
   python3 scripts/publish.py --dry-run
   ```

4. Merge the change into `main` through a pull request, then tag the merge commit and push
   the tag:

   ```sh
   git tag v0.2.0 origin/main
   git push origin v0.2.0
   ```

The workflow checks that the tagged commit is on `main` and that the tag matches every
crate's version, then publishes the crates, dependencies first. Versions that are already on
crates.io are skipped, so a failed run can be re-run from the Actions page. Running the
workflow by hand (`workflow_dispatch`) only does the dry run, even from a tag.

The job runs in the `crates-io` environment, which GitHub creates on first use. Under
Settings → Environments you can restrict it to `v*` tags or require an approval before
publishing.

A published version cannot be replaced or deleted. If a release is broken, publish a fixed
version and `cargo yank --version <version> <crate>` the broken one.

## Credentials

The workflow uses the `CARGO_REGISTRY_TOKEN` repository secret if it is set and otherwise
crates.io [trusted publishing](https://crates.io/docs/trusted-publishing).

- **First release.** crates.io accepts five new crates at once and then one every ten
  minutes, so publishing all eleven takes about an hour. Trusted publishing cannot be set up
  for crates that do not exist yet, and its tokens last only 30 minutes. Create an API token
  at <https://crates.io/settings/tokens> with the `publish-new` and `publish-update` scopes and
  store it as the `CARGO_REGISTRY_TOKEN` secret. Alternatively run the first release locally
  after `cargo login`:

  ```sh
  python3 scripts/publish.py
  ```

- **Later releases.** On crates.io, add a trusted publisher to each crate (repository
  `interface95/supersocket-rs`, workflow `release.yml`, environment `crates-io`), then delete
  the secret and the token. New versions of existing crates have a burst of 30 before the
  rate limit applies, so a release fits well within the token's 30 minutes.

To add a co-owner to every crate, run `cargo owner --add <github-user> <crate>` for each one.
