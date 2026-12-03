# Dirspool release

Build the release artifacts locally:

```sh
dryad run build --scope=release
```

The `release-artifacts` output collects the Linux and macOS binaries for amd64
and arm64 as `dirspool-<os>-<arch>` alongside `SHA256SUMS`. The files are in
`dyd/sprouts/deployments/release/dyd/dependencies/stem~output=release-artifacts/dyd/assets/`.
The version comes from `dyd/roots/components/dirspool/dyd/traits/version` and is
embedded in each binary (`dirspool --version`). Building does not publish or tag
anything.

Publish the Git tag separately:

```sh
dryad run publish-release-tag --scope=release
```

This creates `release-<version>` at `HEAD` if it does not exist locally, or
reuses the existing local tag without moving it. It pushes to `origin` by
default; append `-- REMOTE` to choose another remote. It does not upload binaries.
