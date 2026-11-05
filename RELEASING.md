# Releasing

## Before a release

- Start from a clean checkout of `main` and confirm CI is green on the intended release commit.
- Run the local checks: `go test -race ./...` and `go vet ./...`.
- Confirm the documentation and examples describe the current API and that the
  target platform supports any Unix-specific features used by the release (FIFO
  creation and Unix-domain sockets are platform dependent).
- Before a stable release, resolve or explicitly accept the implementation
  limitations listed in the README, including FIFO creation, ineffective file
  timeouts, repeated TCP close behavior, and inaccurate `Status().IsOpen()`.
- Choose a semantic version. While the module is `v0.x`, its API is unstable; `v1.0.0` and later v1 releases signal a stable API.

## Publish

1. Create and push an annotated tag for the version, for example:

   ```sh
   git tag -a v0.1.0 -m "Release v0.1.0"
   git push origin v0.1.0
   ```

2. Create a GitHub Release for that tag, with concise release notes.
3. Never move or recreate a published version tag. Publish a new patch version to correct a release.

Go module major versions v2 and later require a matching `/vN` suffix in the module path (and import paths), as well as corresponding major-version tags. This repository currently declares `github.com/EnvelopeInc/urihandler`, without such a suffix. Release steps are manual; the CI workflow tests pushes, tags, and pull requests, but does not publish module versions automatically.

## Verify availability

After publishing, verify the exact version resolves through the Go module proxy, then verify a consumer can fetch it:

```sh
GOPROXY=https://proxy.golang.org go list -m github.com/EnvelopeInc/urihandler@v0.1.0
tmp="$(mktemp -d)"
cd "$tmp"
go mod init example.com/urihandler-consumer
GOPROXY=https://proxy.golang.org go get github.com/EnvelopeInc/urihandler@v0.1.0
```

Replace `v0.1.0` with the released version. Allow time for proxy and pkg.go.dev indexing; check the version at [pkg.go.dev](https://pkg.go.dev/github.com/EnvelopeInc/urihandler) after it becomes available.
