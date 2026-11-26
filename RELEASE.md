# Go module release

## `v0.1.0` release notes

This pre-v1 release introduces URI-based I/O for regular files, FIFOs, TCP,
Unix stream sockets and UDP. It includes TCP and Unix listeners, reusable
buffers with explicit ownership, bounded output queues, typed codecs and
optional UDP record packing.

Requires Go 1.23 or newer on Linux or macOS. There are no third-party Go
dependencies. This is not a drop-in replacement for the older constructor API;
use `OpenInput`, `OpenOutput` and `Listen`. See the [README](README.md) for the
API and [the runnable example](example_test.go) for a file transfer.

## Before tagging

- Confirm that the owner authorizes publication and add the approved `LICENSE`
  to the release commit. pkg.go.dev restricts documentation display for packages
  without a recognized redistributable license.
- Confirm that `origin` is the authorized public repository for
  `github.com/EnvelopeInc/urihandler`, the path declared in `go.mod`. If publishing
  elsewhere, update the module path, imports and documentation before release.
- Check existing releases and tags in the destination repository and published
  module versions. `v0.1.0` is a candidate, not a reserved version. Choose an
  unused version appropriate to that history; never move or reuse a published
  version. If choosing a new major version at v2 or above, update the module
  path and imports to use the required `/vN` suffix first.
- Land the release changes and confirm all four CI jobs are green on the exact
  commit to be tagged. Check that the tagged source will contain the approved
  license and no private material. Publishing a tag can make the source
  cacheable by the public Go module proxy.

## Publish and verify

From the clean checkout of the tested release commit, after the checks above:

```sh
git tag -a v0.1.0 -m 'urihandler v0.1.0'
git push origin refs/tags/v0.1.0
```

The public Git tag is the Go module release; there is no separate archive upload.
Create a GitHub Release with the notes above. Substitute the chosen
version throughout if it differs from `v0.1.0`.

From a new empty directory, verify that a consumer can fetch and build the
published module without a workspace or local replacement:

```sh
export GOWORK=off GOPROXY=https://proxy.golang.org GOSUMDB=sum.golang.org
export GOPRIVATE= GONOPROXY= GONOSUMDB=
go mod init example.com/urihandler-release-check
go get github.com/EnvelopeInc/urihandler@v0.1.0
go test github.com/EnvelopeInc/urihandler -run '^Example_fileTransfer$' -count=1 -v
```

Check [the version page on pkg.go.dev](https://pkg.go.dev/github.com/EnvelopeInc/urihandler@v0.1.0).
If it is not indexed yet, use **Request** on that page after verifying the
module is fetchable. Verify that the page shows the intended version and package
documentation. If a published release needs fixing, publish a new version.
