#ifndef USCREEN_PREVIEW_ENCODER_H
#define USCREEN_PREVIEW_ENCODER_H

#include <stdbool.h>
#include <libavcodec/avcodec.h>
#include <libavformat/avformat.h>

bool av_ok(int result, const char *operation);
bool open_avi(AVFormatContext **out, const AVCodecContext *codec);
bool write_picture(AVCodecContext *codec, AVFormatContext *muxer, AVFrame *frame, AVPacket *packet);

#ifdef USCREEN_DESKTOP_CAPTURE
int desktop_full(int argc, char **argv);
#endif

#endif
