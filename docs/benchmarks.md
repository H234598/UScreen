# Benchmarks

Numbers measured by the project, with the method, so they can be reproduced
or argued with. They are from one machine and one tablet; other hardware will
differ.

## Test configuration

| | |
| --- | --- |
| Date | 2026-08-26 to 2026-08-31 |
| UScreen | 1.0.0 – 1.1.0 |
| Host | Laptop, NVIDIA GeForce RTX 5060 Laptop GPU, Bazzite (Fedora Atomic) with KDE Plasma 6 on Wayland, kernel 7.2 |
| Tablet | Samsung Galaxy Tab S9 Ultra (Snapdragon 8 Gen 2), 2960×1848 @ 90 Hz |
| Link | USB-C cable, adb over USB; Wi-Fi tests on a 5 GHz (tablet) / 6 GHz (host) link to the same router, RSSI −37 / −44 dBm |
| Stream | 2960×1848, 90 fps target, constant-quality VBR (`quality = 12`, `bitrate` cap 60 Mbps), H.264 NVENC unless stated |
| Desktop content | a mostly static desktop with occasional window movement; bitrate on a static desktop settles around 0.5–4 Mbps |

## How latency is measured

The daemon stamps each encoded frame with a sequence number and a host
timestamp. The app encodes that sequence in the decoder's presentation
timestamp and echoes it over the input socket after Android's
`onFrameRendered` callback. The host reports these timings every five seconds.

- **Encode→render ACK** measures encoder output to the host receiving the
  acknowledgement. It includes send queues, transport in both directions,
  tablet processing, and delivery of the Android callback.
- **Tablet arrival→output release** and **output release→callback** split
  the elapsed time on the tablet. A usable codec render timestamp also gives
  an estimate that excludes callback delivery time and still includes the
  return transport. Android can delay or batch the callback.
- **Mirror write start→video arrival + callback→host ACK** uses the same
  frame's encode→ACK time, then subtracts the time before the host starts
  writing and the time spent on the tablet. It includes the local socket
  write and both directions of transport.

These intervals need no clock synchronisation. Capture is measured separately
(`capture→fifo`, typically 8–20 ms at 90 Hz). To measure when a picture actually
changes, compare a known visual marker on the source and tablet and account
for the capture or readback overhead.

Set `RUST_LOG=uscreen=debug` for the daemon to collect the periodic capture,
encoder throughput, and latency reports.

## Results

### Encode→render ACK over USB

| codec | p50 | p95 | notes |
| --- | --- | --- | --- |
| H.264 (NVENC) | 18–22 ms | 23–31 ms | default |
| HEVC (NVENC) | 15–18 ms | 20–23 ms | tablet has a dedicated low-latency HEVC decoder |
| HEVC Main10 (10-bit) | 16–17 ms | 19–22 ms | no measurable cost over 8-bit |

In the ~22 ms H.264 measurement, tablet arrival→callback took about 15 ms.
Host-side queueing and transport in both directions accounted for about
5–7 ms. The tablet's decoder is ~7–8 ms fixed plus ~1.2 ms
per megapixel, which is why `stream_scale = 2` (a quarter of the pixels)
brought p50 from 22 ms to 16 ms at the cost of softer text.

### USB vs Wi-Fi (H.264, quiet link)

| | USB | Wi-Fi, no radio lock | Wi-Fi, with lock (1.0.0+) |
| --- | --- | --- | --- |
| p50 (median of 5-second windows) | 22.0 ms | 32.0 ms | 22.8 ms |
| p95 (median of windows) | 25.3 ms | 113.7 ms | 78.6 ms |
| windows with p95 < 60 ms | 7/7 | 14/73 | 10/31 |
| worst single frame | 32 ms | 5775 ms | 2546 ms |

The app's low-latency Wi-Fi lock fixed the median (Android was dozing the
radio between frames). The tail is the wireless medium and the router, and no
signal strength fixes it — these figures are from a link with none of the
usual excuses. Wi-Fi stays a fallback.

### Host CPU

| encoder path | pipeline CPU (helper + encoder) |
| --- | --- |
| ffmpeg child process (default) | ~190 % of a core |
| in-process libavcodec (`--features inproc-encoder`) | ~97 % |

Latency identical either way; the encoder is not on the critical path.

Capture helper while the output is disabled (tablet unplugged, or graphics-
tablet mode): 96 % of a core before 0.4.0 (a poll loop with a deadline in the
past), 1.6 % after.

With ffmpeg 8 the encoder process was found at ~280 % of a core: the BT.709
tags passed as output options made ffmpeg convert every frame through RGB on
the CPU. Tagging the input instead (1.2.0) brings it to ~12 % at 90 fps.

### Frame rate ceiling of the EVDI capture cycle

The cycle is serial by the driver's design: the compositor renders the
virtual output and copies it out of the GPU into the EVDI framebuffer, the
helper copies that into its own buffer, and only then does the compositor
start the next frame. Measured on the reference laptop at 2960×1848 under
continuous motion (the helper prints both halves every 5 s):

| half of the cycle | 1.1.0 | 1.2.0 |
| --- | --- | --- |
| compositor answers a request | 9–11 ms | 9–11 ms |
| helper copies the frame (`evdi_grab_pixels`) | 6.3–6.7 ms | 4.0–5.0 ms (huge pages) |
| frames delivered at a 90 fps target | 52–57 /s | 58–63 /s |

So native resolution tops out around 60 frames/s on this hardware whatever
the target is, and the compositor's copy is the part nothing on our side can
shorten. `stream_scale` does not help here (it scales after the grab); a
smaller virtual mode does. A capture path that takes the frame from the
compositor as a GPU buffer (PipeWire/dmabuf) would remove both copies and is
on the roadmap.

## Limitations

- One host, one tablet model. The tablet's decoder dominates the budget, so
  other tablets will land elsewhere; a Snapdragon 8 Gen 2 is a fast one.
- The wire figure lumps adb, USB and the app's socket read together.
- "Windows with p95 < 60 ms" is a coarse stutter indicator, not a standard.
- No measurement yet of AMD/Intel VAAPI encoders or of libx264.

Reports with other hardware are welcome as
[compatibility issues](https://github.com/majmichu1/UScreen/issues/new?template=compatibility.yml);
the daemon's `Latency encode→render ACK` debug log is all it takes.
