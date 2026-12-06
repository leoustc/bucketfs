# BucketFS Makefile

CC      := gcc
VERSION_STR ?= $(shell cat ../VERSION 2>/dev/null || echo unknown)
CFLAGS  := -O2 -Wall -Wextra -pthread -D_FILE_OFFSET_BITS=64 -DVERSION_STR=\"$(VERSION_STR)\"
LDFLAGS :=
LDLIBS  :=

# Use pkg-config for FUSE3
FUSE_CFLAGS := $(shell pkg-config fuse3 expat --cflags)
FUSE_LIBS   := $(shell pkg-config fuse3 expat --libs)

# Libraries
LDLIBS += $(FUSE_LIBS) -lcurl -lssl -lcrypto

# Sources / targets
SRC := bucketfs.c
BIN := bucketfs

.PHONY: all clean install uninstall

all: $(BIN)

$(BIN): $(SRC) ../VERSION
	$(CC) $(CPPFLAGS) $(CFLAGS) $(FUSE_CFLAGS) -o $@ $(SRC) $(LDLIBS)

install: $(BIN)
	install -d /usr/local/bin
	install -m 0755 $(BIN) /usr/local/bin/$(BIN)

uninstall:
	rm -f /usr/local/bin/$(BIN)

clean:
	rm -f $(BIN) *.o
