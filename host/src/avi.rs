//! Cuts ffmpeg's AVI output back into encoded frames.
//!
//! Raw Annex B has no end-of-frame marker: a frame only ends where a later one
//! starts. UScreen sends frames only when the screen changes, so "later" can be
//! hundreds of milliseconds away. An AVI chunk states its size up front and
//! carries the encoder's packet untouched, so a frame can leave the moment it
//! is complete.

use anyhow::{bail, Context, Result};
use bytes::BufMut;
use std::ops::Range;
use tokio::io::{AsyncRead, AsyncReadExt};

const MOVI: &[u8] = b"movi";
const VIDEO_CHUNK: &[u8] = b"00dc";
const CHUNK_HEADER_BYTES: usize = 8;
/// ffmpeg's AVI header is a few kilobytes. Anything past this is not AVI.
const MAX_HEADER_BYTES: usize = 1 << 20;
/// Far above any real frame. A larger size means the stream lost sync.
const MAX_CHUNK_BYTES: usize = 256 << 20;

#[derive(Default)]
pub struct AviDemuxer {
    buffer: Vec<u8>,
    in_movi: bool,
    start: usize,
    incomplete_chunk_bytes: usize,
    frames: Vec<Range<usize>>,
    include_empty_frames: bool,
}

impl AviDemuxer {
    /// Keep AVI timestamp gaps when matching output to input frame ordinals.
    pub fn with_empty_frames() -> Self {
        Self { include_empty_frames: true, ..Self::default() }
    }

    /// Add bytes from the encoder and borrow each completed frame until the next read.
    pub fn push(&mut self, data: &[u8]) -> Result<impl Iterator<Item = &[u8]> + '_> {
        self.prepare_read(data.len());
        self.buffer.extend_from_slice(data);
        self.scan_frames()
    }

    /// Read directly into the demux buffer, keeping the caller's read limit.
    pub(crate) async fn read_frames<'avi>(
        &'avi mut self,
        reader: &mut (impl AsyncRead + Unpin),
        max_read: usize,
    ) -> Result<(usize, impl Iterator<Item = &'avi [u8]> + 'avi)> {
        self.prepare_read(max_read);
        self.buffer.reserve(max_read);
        let count = reader.read_buf(&mut (&mut self.buffer).limit(max_read)).await
            .context("Read error from encoder")?;
        Ok((count, self.scan_frames()?))
    }

    fn prepare_read(&mut self, incoming: usize) {
        let retained = self.buffer.len() - self.start;
        if retained == 0 {
            self.buffer.clear();
            self.start = 0;
        } else if self.start != 0 {
            // If we will need to reclaim the prefix before this chunk
            // finishes, move its short tail now, before more data arrives.
            let chunk_end = self.start + retained.max(self.incomplete_chunk_bytes);
            let room = self.buffer.capacity().saturating_sub(chunk_end);
            if retained < CHUNK_HEADER_BYTES || incoming > room {
                self.buffer.drain(..self.start);
                self.start = 0;
            }
        }
        self.frames.clear();
    }

    fn scan_frames(&mut self) -> Result<impl Iterator<Item = &[u8]> + '_> {
        if self.in_movi || self.skip_header()? {
            self.scan_chunks()?;
        }
        Ok(self.frames.iter().map(|frame| &self.buffer[frame.clone()]))
    }

    fn scan_chunks(&mut self) -> Result<()> {
        let mut pos = self.start;
        self.incomplete_chunk_bytes = 0;
        while let Some(header) = self.buffer.get(pos..pos + CHUNK_HEADER_BYTES) {
            let (tag, size) = header.split_at(4);
            let size = u32::from_le_bytes([size[0], size[1], size[2], size[3]]) as usize;
            if size > MAX_CHUNK_BYTES {
                bail!("AVI chunk of {} bytes: the encoder stream lost sync", size);
            }

            let start = pos + CHUNK_HEADER_BYTES;
            // AVI pads every chunk to an even length.
            let next = start + size + (size & 1);
            if next > self.buffer.len() {
                self.incomplete_chunk_bytes = next - pos;
                break;
            }
            // ffmpeg writes empty chunks for skipped timestamps.
            if tag == VIDEO_CHUNK && (size > 0 || self.include_empty_frames) {
                self.frames.push(start..start + size);
            }
            pos = next;
        }
        // Keep the frame slices stable until the caller finishes packetizing.
        self.start = pos;
        Ok(())
    }

    /// Drop everything up to the first chunk. Searches for the `movi` list
    /// rather than walking the header: ffmpeg cannot seek back on a pipe to
    /// fill in list sizes, so they are not reliable here.
    fn skip_header(&mut self) -> Result<bool> {
        match self.buffer.windows(MOVI.len()).position(|w| w == MOVI) {
            Some(at) => {
                self.start = at + MOVI.len();
                self.in_movi = true;
                Ok(true)
            }
            None if self.buffer.len() > MAX_HEADER_BYTES => {
                bail!("no AVI frame data in the first {} bytes", MAX_HEADER_BYTES)
            }
            None => Ok(false),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn chunk(tag: &[u8], payload: &[u8]) -> Vec<u8> {
        let mut data = tag.to_vec();
        data.extend_from_slice(&(payload.len() as u32).to_le_bytes());
        data.extend_from_slice(payload);
        if payload.len() % 2 == 1 {
            data.push(0);
        }
        data
    }

    fn header() -> Vec<u8> {
        let mut data = b"RIFF\0\0\0\0AVI LIST\xc0\0\0\0hdrl".to_vec();
        data.extend_from_slice(&[0; 192]);
        data.extend_from_slice(b"LIST\0\0\0\0movi");
        data
    }

    #[tokio::test(start_paused = true)]
    async fn direct_reads_keep_partial_chunks_across_cancellation_and_respect_the_limit() {
        use std::time::Duration;
        use tokio::io::AsyncWriteExt;

        let mut initial = header();
        initial.extend(chunk(b"00dc", b"first"));
        let next = chunk(b"00dc", b"second");
        initial.extend_from_slice(&next[..9]);
        let (mut writer, mut reader) = tokio::io::duplex(512);
        let mut avi = AviDemuxer::with_empty_frames();
        writer.write_all(&initial).await.unwrap();
        {
            let (read, frames) = avi.read_frames(&mut reader, 512).await.unwrap();
            assert_eq!(read, initial.len());
            assert!(frames.eq([b"first".as_slice()]));
        }
        assert!(tokio::time::timeout(Duration::from_millis(1), avi.read_frames(&mut reader, 512))
            .await.is_err());

        writer.write_all(&next[9..]).await.unwrap();
        writer.write_all(&chunk(b"00dc", b"")).await.unwrap();
        {
            let (read, frames) = avi.read_frames(&mut reader, next.len() - 9).await.unwrap();
            assert_eq!(read, next.len() - 9);
            assert!(frames.eq([b"second".as_slice()]));
        }
        let (read, frames) = avi.read_frames(&mut reader, 512).await.unwrap();
        assert_eq!(read, CHUNK_HEADER_BYTES);
        assert!(frames.eq([b"".as_slice()]));
    }

    #[test]
    fn returns_a_frame_as_soon_as_its_chunk_is_complete() {
        let mut avi = AviDemuxer::default();
        assert!(avi.push(&header()).unwrap().next().is_none());
        assert!(avi.push(&chunk(b"00dc", b"frame")).unwrap().eq([b"frame".as_slice()]));
    }

    #[test]
    fn reassembles_a_frame_split_across_reads() {
        let mut avi = AviDemuxer::default();
        let mut data = header();
        data.extend(chunk(b"00dc", b"frame"));
        let (first, rest) = data.split_at(data.len() - 3);
        assert!(avi.push(first).unwrap().next().is_none());
        assert!(avi.push(rest).unwrap().eq([b"frame".as_slice()]));
    }

    #[test]
    fn finds_the_frame_data_when_the_marker_is_split_across_reads() {
        let mut avi = AviDemuxer::default();
        let mut data = header();
        data.extend(chunk(b"00dc", b"frame"));
        let split = data.windows(4).position(|w| w == MOVI).unwrap() + 2;
        assert!(avi.push(&data[..split]).unwrap().next().is_none());
        assert!(avi.push(&data[split..]).unwrap().eq([b"frame".as_slice()]));
    }

    #[test]
    fn splits_several_frames_in_one_read_and_honours_padding() {
        let mut avi = AviDemuxer::default();
        let mut data = header();
        data.extend(chunk(b"00dc", b"odd"));
        data.extend(chunk(b"00dc", b"even"));
        assert!(avi.push(&data).unwrap().eq([b"odd".as_slice(), b"even".as_slice()]));
    }

    #[test]
    fn skips_empty_and_unrelated_chunks() {
        let mut avi = AviDemuxer::default();
        let mut data = header();
        data.extend(chunk(b"00dc", b""));
        data.extend(chunk(b"JUNK", b"padding"));
        data.extend(chunk(b"00dc", b"frame"));
        assert!(avi.push(&data).unwrap().eq([b"frame".as_slice()]));
    }

    #[test]
    fn keeps_empty_video_chunks_when_matching_input_ordinals() {
        let mut avi = AviDemuxer::with_empty_frames();
        let mut data = header();
        data.extend(chunk(b"00dc", b"first"));
        data.extend(chunk(b"00dc", b""));
        data.extend(chunk(b"JUNK", b"padding"));
        data.extend(chunk(b"00dc", b"third"));
        assert!(avi.push(&data).unwrap().eq([b"first".as_slice(), b"", b"third"]));
    }

    #[test]
    fn keeps_only_the_incomplete_tail_after_a_batch_of_frames() {
        let mut avi = AviDemuxer::default();
        let mut data = header();
        data.extend(chunk(b"00dc", b"first"));
        data.extend(chunk(b"00dc", b"second"));
        let split = data.len() - 3;
        assert!(avi.push(&data[..split]).unwrap().eq([b"first".as_slice()]));
        assert!(avi.push(&data[split..]).unwrap().eq([b"second".as_slice()]));
        assert!(avi.push(&[]).unwrap().next().is_none());
    }

    #[test]
    fn rejects_a_chunk_size_that_means_lost_sync() {
        let mut avi = AviDemuxer::default();
        let mut data = header();
        data.extend(chunk(b"00dc", b"valid frame"));
        data.extend_from_slice(b"00dc\xff\xff\xff\xff");
        assert!(avi.push(&data).is_err());
    }

    #[test]
    fn rejects_a_stream_that_is_not_avi() {
        let mut avi = AviDemuxer::default();
        assert!(avi.push(&vec![0; MAX_HEADER_BYTES + 1]).is_err());
    }
}
