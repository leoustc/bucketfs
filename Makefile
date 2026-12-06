.PHONY: help build test test-sidecar clean

OUT_DIR ?= $(CURDIR)/build

help:
	@echo "make build  Build a Debian package into build/"
	@echo "make test   Run loopback lifecycle regression tests"
	@echo "make test-sidecar  Run local sidecar and example tests"
	@echo "make clean  Remove local build artifacts"

build:
	OUT_DIR="$(OUT_DIR)" ./deb-package/build-deb.sh

test:
	sh tests/run.sh

test-sidecar:
	sh -n sidecar/entrypoint.sh
	sh -n sidecar/namespace.sh
	python3 -B sidecar/test.py
	python3 -B sidecar/example/test.py
	python3 -B sidecar/test_namespace.py

clean:
	$(MAKE) -C src clean
	rm -rf -- "$(CURDIR)/build"
