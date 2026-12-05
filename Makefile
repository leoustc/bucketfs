.PHONY: help build clean

OUT_DIR ?= $(CURDIR)/build

help:
	@echo "make build  Build a Debian package into build/"
	@echo "make clean  Remove local build artifacts"

build:
	OUT_DIR="$(OUT_DIR)" ./deb-package/build-deb.sh

clean:
	$(MAKE) -C src clean
	rm -rf -- "$(CURDIR)/build"
