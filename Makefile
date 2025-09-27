GO = go

BINDIR = dist
SRCDIR = ./backend

GO_FILES          := $(shell find $(SRCDIR) -type f -name '*.go' -print)
ROOT_PACKAGE      := $(shell cd $(SRCDIR) && go list -m)
COMMAND_PACKAGES  := $(shell cd $(SRCDIR) && go list ./cmd/...)
BINARIES          := $(COMMAND_PACKAGES:$(ROOT_PACKAGE)/cmd/%=$(BINDIR)/%)
SRCDIR_TO_ROOTDIR := $(shell realpath --relative-to=$(SRCDIR) .)

LDFLAGS = -ldflags "-s -w"
OPTIONS = $(LDFLAGS) -trimpath

.PHONY: build
build: $(BINARIES)

$(BINARIES): $(GO_FILES)
	@cd $(SRCDIR) && $(GO) build -o $(SRCDIR_TO_ROOTDIR)/$@ $(OPTIONS) $(@:$(BINDIR)/%=$(ROOT_PACKAGE)/cmd/%)


.PHONY: clean
clean:
	@rm -rf $(BINDIR)
