[English](./packaging.md) | [한국어](./packaging.ko.md)

# Packaging and Release (Core / Bindings Separation)

## 1. Goals

- Release Core (`libzlink`) and bindings (Node/Python/Java/.NET/C++) as **separate processes**.
- After the Core release is complete, bindings go through language-specific modifications/verification and are published with **individual tags**.
- Maintain both Conan and vcpkg (overlay port).

## 2. Tag Conventions

- Core: `core/vX.Y.Z`
- Node: `node/vA.B.C`
- Python: `python/vA.B.C`
- Java: `java/vA.B.C`
- .NET: `dotnet/vA.B.C`
- C++ binding: `cpp/vA.B.C`

Number rules are owned by the [versioning policy](./versioning.md): Core `MAJOR.MINOR`, binding `CORE_MAJOR.CORE_MINOR.N`, framework `MAJOR.MINOR.HOTFIX`.

## 3. GitHub Actions

### Core Release

- Workflow: `.github/workflows/build.yml`
- Trigger: create the `core/v*` tag, then `workflow_dispatch` on that tag ref; pushing the tag alone starts nothing
- Artifacts:
  - Platform-specific core native archives
  - Source tarball
  - Checksums
- Conan release workflow: `.github/workflows/core-conan-release.yml`

### Bindings Release

- Workflow: `.github/workflows/bindings-release.yml`
- Triggers:
  - Language-specific tags (`node/v*`, `java/v*`, `cpp/v*`, `go/v*`, `python/v*`, `rust/v*`); `release-dotnet.yml` handles `dotnet/v*`
  - `workflow_dispatch` (specify target/version)
- Actions:
  - Validate language-specific version files
  - Run language-specific tests/packaging
  - Create GitHub Release if needed
  - Publish to npm/Maven if needed; `release-dotnet.yml` publishes to NuGet

Required accounts/secrets: internal document (`zlink/ops/release-accounts.md` in the private repository zlinksystems/docs)

## 4. Conan

Managed based on the Core source tarball.

Official distribution (ConanCenter) is recipe PR-based; uploading to an internal remote is optional.

### Related Files

| File | Path |
|------|------|
| conanfile | `core/packaging/conan/conanfile.py` |
| conandata | `core/packaging/conan/conandata.yml` |
| README | `core/packaging/conan/README.md` |

### Update Procedure

1. Release `core/vX.Y.Z` tag
2. Verify tarball URL/sha256
3. Update `conandata.yml`
4. Run `conan create . --version X.Y.Z`

## 5. vcpkg (overlay port)

Official distribution (vcpkg ports) is PR-based; the overlay port is maintained for development/verification.

### Related Files

| File | Path |
|------|------|
| portfile | `vcpkg/ports/zlink/portfile.cmake` |
| vcpkg.json | `vcpkg/ports/zlink/vcpkg.json` |
| README | `vcpkg/README.md` |

### Update Procedure

1. Release `core/vX.Y.Z` tag
2. Update `version-string` in `vcpkg/ports/zlink/vcpkg.json`
3. Verify overlay installation:

```bash
vcpkg install zlink --overlay-ports=./vcpkg/ports
```

## 6. Bindings Release Operation Example

1. Release Core `core/v0.10.0`
2. Modify/verify Node binding
3. Publish Node only with `node/v1.3.0` tag
4. Publish Python separately with `python/v0.10.2` when ready

## 7. Public Release Order: Bindings (Four Languages) → Framework

Publish the C++, Node.js, Java, and .NET bindings against Core 0.17.3 first. Confirm that each
binding can be installed from its public channel, then publish Framework 0.10.0. Do not reverse
the order by publishing a Framework package that references an unavailable binding.

## 8. Checklist

- [ ] Update Core `VERSION`
- [ ] Release Core tag (`core/vX.Y.Z`)
- [ ] Update Conan metadata
- [ ] Update vcpkg overlay version
- [ ] Update version files for each binding
- [ ] Release each binding individually with its own tag
- [ ] Verify public installation of the C++, Node.js, Java, and .NET bindings
- [ ] Release Framework after the bindings

## 9. Related documents

- [Build and release pipeline at a glance](./release-pipeline.md)
- [Framework/bindings dependency boundary](./framework-bindings-dependency-boundary.ko.md)
- [Local package scripts](../../scripts/local-package/README.ko.md)
