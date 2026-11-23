# Build the manager binary
FROM golang:1.27.4 AS builder

ARG BUILDOS
ARG TARGETARCH

WORKDIR /workspace
# Copy the Go Modules manifests
COPY go.mod go.mod
COPY go.sum go.sum
# cache deps before building and copying source so that we don't need to re-download as much
# and so that source changes don't invalidate our downloaded layer
RUN go mod download

# Copy the whole repo, .git included. The Go toolchain reads .git to stamp the
# main module version (tag or pseudo-version) in the binary build info, which
# is what image scanners report. Copying only some files would make the tree
# look dirty and produce a "+dirty" version.
COPY . .

# Build. The package is built (not main.go), otherwise the Go toolchain does
# not stamp the module version and vcs info.
RUN CGO_ENABLED=0 GOOS=$BUILDOS GOARCH=$TARGETARCH go build -a -o manager ./cmd

# Use distroless as minimal base image to package the manager binary
# Refer to https://github.com/GoogleContainerTools/distroless for more details
FROM gcr.io/distroless/static:nonroot

ARG GIT_VERSION=unknown
ARG GIT_COMMIT=unknown

LABEL org.opencontainers.image.url="https://projectsveltos.io" \
      org.opencontainers.image.documentation="https://website.projectsveltos.io/license" \
      org.opencontainers.image.licenses="LicenseRef-Sveltos-Binary" \
      org.opencontainers.image.vendor="projectsveltos" \
      org.opencontainers.image.title="techsupport" \
      org.opencontainers.image.description="Collects techsupport bundles from management and managed clusters. Free to use; some features require a Sveltos Enterprise license." \
      org.opencontainers.image.version="$GIT_VERSION" \
      org.opencontainers.image.revision="$GIT_COMMIT"

WORKDIR /
# LICENSE-BINARY (not the repository LICENSE) is the license that applies to
# this image. Scanners look for it in /licenses.
COPY LICENSE-BINARY /licenses/LICENSE
COPY --from=builder /workspace/manager .
USER 65532:65532

ENTRYPOINT ["/manager"]
