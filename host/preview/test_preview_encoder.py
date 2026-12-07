#!/usr/bin/env python3
"""Exercise the encoder's streaming stdin and stdout, without a display."""

import os
from pathlib import Path
import re
import select
import struct
import subprocess
import sys
import time


WIDTH, HEIGHT = 960, 600
LUMA_BYTES = WIDTH * HEIGHT


class AviFrames:
    def __init__(self):
        self.pending = bytearray()
        self.started = False

    def push(self, data):
        self.pending.extend(data)
        if not self.started:
            index = self.pending.find(b"movi")
            if index < 0:
                return []
            assert self.pending[:4] == b"RIFF" and self.pending[8:12] == b"AVI "
            del self.pending[:index + 4]
            self.started = True
        frames = []
        while len(self.pending) >= 8:
            kind, size = struct.unpack_from("<4sI", self.pending)
            end = 8 + size + (size & 1)
            if end > len(self.pending):
                break
            if kind in (b"00dc", b"00db"):
                frames.append(bytes(self.pending[8:8 + size]))
            del self.pending[:end]
        return frames


def next_picture(child, reader):
    deadline = time.monotonic() + 3
    while True:
        left = deadline - time.monotonic()
        assert left > 0 and select.select([child.stdout], [], [], left)[0], "encoder buffered an input frame"
        chunk = os.read(child.stdout.fileno(), 64 * 1024)
        assert chunk, "encoder exited without a frame"
        frames = reader.push(chunk)
        if frames:
            assert len(frames) == 1, "one input must produce exactly one AVI frame"
            return frames[0]


def nal_types(frame):
    return {nal[0] & 31 for nal in re.split(rb"\x00\x00(?:\x00)?\x01", frame) if nal}


def sample_frames():
    base = bytearray([42]) * LUMA_BYTES + bytearray([128]) * (LUMA_BYTES // 2)
    changed = base.copy()
    for y in range(104, 119):
        for x in range(104, 119):
            if x in (104, 111) or y in (104, 111):
                changed[y * WIDTH + x] = 179
    chroma_only = changed.copy()
    chroma_only[LUMA_BYTES::2] = bytes([176]) * (LUMA_BYTES // 4)
    return [base, base, changed, changed, base, base, changed, changed, chroma_only]


def check_stream(command, visible_height, repeat_input=False):
    probe = subprocess.run([*command, "--check"], capture_output=True, check=True, timeout=5)
    expected_capability = b"repeat-input-v1\n" if repeat_input else b"static-resume-v1\n"
    assert probe.stdout == expected_capability
    packets = []
    with subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE) as child:
        try:
            reader = AviFrames()
            previous = None
            for index, frame in enumerate(sample_frames()):
                repeat = repeat_input and frame is previous
                if repeat_input:
                    child.stdin.write(b"\x01" if repeat else b"\x00")
                if not repeat:
                    child.stdin.write(frame)
                child.stdin.flush()
                packet = next_picture(child, reader)
                packets.append(packet)
                previous = frame
                nals = nal_types(packet)
                if index == 0:
                    geometry = subprocess.check_output(
                        ["ffprobe", "-v", "error", "-threads", "1", "-f", "h264", "-i", "pipe:0",
                         "-show_entries", "stream=width,height", "-of", "csv=p=0:s=x"],
                        input=packet, timeout=5,
                    )
                    assert geometry.strip() == f"{WIDTH}x{visible_height}".encode(), geometry
                if index in (0, 8):
                    raw = subprocess.check_output(
                        ["ffmpeg", "-v", "error", "-threads", "1", "-f", "h264", "-i", "pipe:0",
                         "-frames:v", "1", "-threads", "1", "-f", "rawvideo", "-pix_fmt", "yuv420p", "pipe:1"],
                        input=packet, timeout=5,
                    )
                    assert len(raw) == WIDTH * visible_height * 3 // 2
                    assert abs(raw[WIDTH * (visible_height - 1) + WIDTH // 2] - 42) <= 3
                    if index == 8:
                        assert abs(raw[WIDTH * visible_height] - 176) <= 3, "chroma-only change was lost"
                    assert {5, 7, 8} <= nals, f"IDR {index} is missing the decoder parameter sets"
                else:
                    assert 1 in nals and 5 not in nals, f"unexpected IDR at {index}"
            child.stdin.close()
            child.stdin = None
            remaining, diagnostic = child.communicate(timeout=5)
            assert child.returncode == 0, diagnostic.decode(errors="replace")
            assert not reader.push(remaining), "an extra frame arrived after clean input EOF"
        finally:
            if child.poll() is None:
                child.kill()
                child.wait(timeout=5)

    partial = subprocess.run(command, input=bytes(129), capture_output=True, timeout=5)
    assert partial.returncode != 0 and b"partial NV12 frame" in partial.stderr
    assert not AviFrames().push(partial.stdout), "partial input must not produce a video frame"
    if repeat_input:
        for invalid in (b"\x01", b"\x02", b"\x00"):
            bad = subprocess.run(command, input=invalid, capture_output=True, timeout=5)
            assert bad.returncode != 0 and not AviFrames().push(bad.stdout)
    return packets


def main(encoder):
    for opts, height in (([], HEIGHT), (["--high-quality"], 608)):
        baseline = check_stream([encoder, *opts], height)
        assert check_stream([encoder, *opts, "--repeat-input"], height, repeat_input=True) == baseline
    print("Both AVC preview profiles preserve visible size, streaming, IDR and EOF handling")


if __name__ == "__main__":
    main(Path(sys.argv[1]).resolve())
