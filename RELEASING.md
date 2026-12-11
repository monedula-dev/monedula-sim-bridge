# Releasing

The checklist for cutting a tagged release. `CHANGELOG.md` carries an
`## [Unreleased]` section that becomes the version's entry at tag time, and
the release workflow runs a preflight on Linux and Windows before GoReleaser
signs anything.

## Before tagging

On a clean, green `main`:

1. **Pick the version** (semver, tagged with a `v`: `v1.0.0`).
2. **Stamp the CHANGELOG.** Rename `## [Unreleased]` to
   `## [X.Y.Z] - YYYY-MM-DD` and add a fresh empty `## [Unreleased]` above it.
3. **Check SECURITY.md's supported release line** (`X.Y.x`) agrees.
4. **Run the local gate:** `go vet ./...` and `go test -race -count=1 ./...`
   (or let CI run `-race` where it cannot run locally).
5. **Optionally dry-run GoReleaser:** `goreleaser release --snapshot --clean`.
6. **Commit the prep** (`chore(release): prepare X.Y.Z`) and wait for green CI.

## Tagging

```sh
git tag -a vX.Y.Z -m "monedula-sim-bridge X.Y.Z"
git push origin vX.Y.Z
```

The release workflow creates a **draft** release with signed checksums,
`.pem`/`.sig` files and an SBOM per archive. Review the notes and publish it.

## After publishing

- `go install github.com/monedula-dev/monedula-sim-bridge/v2/cmd/monedula-sim-bridge@vX.Y.Z`
  and `--version` print the new version.
- Move the website's version references (the Flock registry entry, the
  sim-bridge docs and their tests) to the new version.
