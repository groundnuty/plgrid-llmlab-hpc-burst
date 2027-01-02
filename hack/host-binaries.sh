# Sourced by hack/release-archive.sh and hack/live-checks.sh; never run.
#
# The host binaries of a release archive, and the one go build that makes them (HBEP-15, Releases).
# hack/release-archive.sh builds the archive's bin/ with it, and hack/live-checks.sh's alpha_build builds an
# alpha row's bin/ with it (and so every prebuilt set, hack/build-alpha-prebuilt.sh), so that a row runs the
# host binaries a release ships, built the same way (the ruling on v0.1.0-alpha.7's gate). Each script adds
# only -o and the packages.
#
# The build: static (CGO_ENABLED=0), for linux amd64 at Go's baseline level (GOAMD64=v1), outside any
# workspace (GOWORK=off), with go.mod read-only (GOFLAGS=-mod=readonly, which replaces whatever GOFLAGS the
# caller has), without the build's directory (-trimpath), and with the VCS stamp (-buildvcs=true): the commit,
# its time, whether the tree was modified, and the version of the main module, which Go reads from the
# repository's tags, the tag that names the commit or else a pseudo-version of it. In a git worktree (a .git
# file, not a directory) Go finds no repository and stamps nothing; a release is never built there.
#
# It is a command prefix and not a function, so that a wrapper that runs a command (flock) can run it:
#   "${HOST_GO_BUILD[@]}" -o OUT ./cmd/NAME...

# The host binaries, each built from ./cmd/<name>.
# shellcheck disable=SC2034 # read by the scripts that source this file
HOST_BINARIES=(hpcburst hpcburst-controller hpcburst-front)

# The go build of a host binary, with the release's environment and flags.
# shellcheck disable=SC2034 # read by the scripts that source this file
HOST_GO_BUILD=(env CGO_ENABLED=0 GOOS=linux GOARCH=amd64 GOAMD64=v1 GOWORK=off GOFLAGS=-mod=readonly go build -trimpath -buildvcs=true)
