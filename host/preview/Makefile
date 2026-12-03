CC ?= cc
PKG_CONFIG ?= pkg-config
CFLAGS ?= -O2
EXE ?= uscreen-preview-encoder
FFMPEG_LIBRARIES = libavformat libavcodec libavutil
DESKTOP_LIBRARIES = libavdevice libavfilter
DESKTOP_CAPTURE ?= $(shell $(PKG_CONFIG) --exists $(DESKTOP_LIBRARIES) && printf 1)
SOURCES = uscreen_preview_encoder.c
ifeq ($(DESKTOP_CAPTURE),1)
FFMPEG_LIBRARIES += $(DESKTOP_LIBRARIES)
SOURCES += desktop_capture.c
DESKTOP_CPPFLAGS = -DUSCREEN_DESKTOP_CAPTURE
endif

.PHONY: all check clean
all: $(EXE)

$(EXE): $(SOURCES) preview_encoder.h
	$(PKG_CONFIG) --exists $(FFMPEG_LIBRARIES)
	$(CC) $(CPPFLAGS) $(DESKTOP_CPPFLAGS) $(CFLAGS) -std=c11 -Wall -Wextra \
	    $$($(PKG_CONFIG) --cflags $(FFMPEG_LIBRARIES)) $(SOURCES) $(LDFLAGS) \
	    $$($(PKG_CONFIG) --libs $(FFMPEG_LIBRARIES)) $(LDLIBS) -o $@

check: $(EXE)
	python3 test_preview_encoder.py $(EXE)

clean:
	rm -f $(EXE)
