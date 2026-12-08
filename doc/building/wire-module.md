# Fetching the Generated wire Module

This document explains how a person who builds the Runtime fetches the generated modules of the `zlink-wire` repository, how the tag is pinned and updated, and what to check when fetching fails. The contract for the repository boundary is owned by [Repository Boundary and Version Pinning](../../framework/doc/framework/common/spec/server/02-channel-transport/06-wire-protocol.en.md); this document defines only the build procedure that keeps that contract.

## How the Modules Are Fetched

A fetch script (`bash scripts/wire/fetch-wire.sh`) unpacks the bundle of the tag pinned by `framework/wire.lock` into `framework/runtime/wire/`. Git does not track this folder. The build of each language Runtime references only this folder, and each language sets that path in one place in its build configuration.

If the fetch method later changes to package publishing, the Runtime reference stays at one place per language, so only that place changes.

## Lock File Format

`framework/wire.lock` records all three of the following values.

| Value | Meaning | Why it is needed |
|---|---|---|
| `tag` | The version tag of `zlink-wire` (`vMAJOR.MINOR.PATCH`) | The version a person reads |
| `commit` | The commit SHA the tag points to | A tag can be moved to another commit, so the commit is checked |
| `sha256` | The sha256 of the bundle (the sha256 of the output of `git ls-tree -r --full-tree HEAD`) | Confirms the bundle built from that commit was not altered. It is based on git objects, so it does not change with line endings, checkout settings, or platform |

The script verifies all three values. If any one differs, it does not unpack the bundle and exits with a non-zero code (2: commit mismatch, 3: sha256 mismatch, 4: download failure, 1: lock file error). A folder unpacked after verification contains a `.verified-commit` file.

## Update Procedure

1. Review the schema change in `zlink-wire` and create a new tag.
2. In this repository, run `bash scripts/wire/fetch-wire.sh --update vX.Y.Z` to write the commit SHA and bundle sha256 of the new tag to `framework/wire.lock`.
3. Review the diff of the lock file. The diff must contain only changes to the three values.
4. Confirm that the codec tests of the four languages pass against the golden fixtures of the new tag.

## When Fetching Fails

The fetch script never skips a failure silently and exits with a non-zero code.

| Situation | Behavior |
|---|---|
| The tag points to a commit different from `commit` in the lock file | Stops. Check in `zlink-wire` whether the tag was moved |
| The sha256 of the downloaded bundle differs from `sha256` | Stops. Does not unpack the bundle |
| The machine is offline or the CI cache has no bundle | Stops. A previously unpacked folder that was not checked against the lock file is not used |
| There is no read permission on `zlink-wire` | Stops. The token used for fetching is not written to logs |

The default build in [Framework Workspace Layout](./framework-workspace.md) can start only when this folder exists, so run the fetch script before building.
