# Build, test and package ARK.
#   make build     the two binaries, in bin/
#   make test      vet and the short test suite
#   make dist      release tarballs and SHA256SUMS for linux and darwin, in dist/
#   make docker    the image, as ark:$(VERSION)
#   make demo      the three-node demo on one machine (docker compose)

VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
COMMIT  ?= $(shell git rev-parse --short=12 HEAD 2>/dev/null)
DATE    ?= $(shell date -u +%Y-%m-%dT%H:%M:%SZ)
PKG      = github.com/Vasant18/ark/internal/buildinfo
LDFLAGS  = -s -w -X $(PKG).Version=$(VERSION) -X $(PKG).Commit=$(COMMIT) -X $(PKG).Date=$(DATE)
PLATFORMS = linux/amd64 linux/arm64 darwin/amd64 darwin/arm64

.PHONY: build vet test dist docker demo clean

build:
	CGO_ENABLED=0 go build -trimpath -ldflags "$(LDFLAGS)" -o bin/ ./cmd/ark ./cmd/arknode

vet:
	go vet ./...

test: vet
	go test -short ./...

dist:
	rm -rf dist && mkdir -p dist
	@for p in $(PLATFORMS); do \
	  os=$${p%/*}; arch=$${p#*/}; name=ark-$(VERSION)-$$os-$$arch; \
	  mkdir -p dist/$$name; \
	  CGO_ENABLED=0 GOOS=$$os GOARCH=$$arch go build -trimpath -ldflags "$(LDFLAGS)" -o dist/$$name/ ./cmd/ark ./cmd/arknode || exit 1; \
	  cp LICENSE README.md dist/$$name/; cp -r examples dist/$$name/; \
	  tar -C dist -czf dist/$$name.tar.gz $$name; rm -rf dist/$$name; \
	done
	cd dist && shasum -a 256 *.tar.gz > SHA256SUMS
	@ls -l dist

docker:
	docker build --build-arg VERSION=$(VERSION) --build-arg COMMIT=$(COMMIT) -t ark:$(VERSION) -t ark:latest .

demo:
	docker compose up -d --build

clean:
	rm -rf bin dist
