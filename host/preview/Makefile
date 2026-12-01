CC ?= cc
PKG_CONFIG ?= pkg-config
CFLAGS ?= -O2
EXE ?= uscreen-preview-encoder
FFMPEG_LIBRARIES = libavformat libavcodec libavutil

.PHONY: all check clean
all: $(EXE)

$(EXE): uscreen_preview_encoder.c
	$(PKG_CONFIG) --exists $(FFMPEG_LIBRARIES)
	$(CC) $(CPPFLAGS) $(CFLAGS) -std=c11 -Wall -Wextra \
	    $$($(PKG_CONFIG) --cflags $(FFMPEG_LIBRARIES)) $< $(LDFLAGS) \
	    $$($(PKG_CONFIG) --libs $(FFMPEG_LIBRARIES)) $(LDLIBS) -o $@

check: $(EXE)
	python3 test_preview_encoder.py $(EXE)

clean:
	rm -f $(EXE)
