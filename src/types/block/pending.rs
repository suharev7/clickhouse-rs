//! A Data, Totals or Extremes packet read as its bytes arrive. What has come
//! is kept between reads: the frames already decompressed and how far the
//! walk over the block got. The block is parsed once, when it is whole, and
//! every frame is decompressed once.

use std::io::{self, Cursor};

use chrono_tz::Tz;

use crate::{
    binary::ReadEx,
    errors::{Error, Result},
    types::{
        block::{
            compressed::{decompress_buffer, frame_len, FRAME_HEAD_SIZE},
            Block,
        },
        column::measure::{BlockWalk, Measure},
    },
};

/// The packet being read, if one is.
#[derive(Default)]
pub(crate) struct PendingBlock {
    /// Whether a packet is half read: the one at the start of the input
    /// until it is whole.
    active: bool,
    /// Where the block starts in the packet: after its type and table name.
    body: usize,
    /// With compression: the end in the packet of the frames decompressed
    /// so far, and what they hold.
    raw_end: usize,
    decoded: Vec<u8>,
    walk: BlockWalk,
    /// How many decoded bytes a parse of a block the walk does not know
    /// last ran out at: it is tried again only on more of them.
    tried: Option<usize>,
    /// How many decoded bytes the walk last found too few: it is not walked
    /// again before more come.
    short: Option<usize>,
}

fn would_block() -> Error {
    io::Error::new(io::ErrorKind::WouldBlock, "would block").into()
}

impl PendingBlock {
    /// Reads the packet at the start of `input`, which holds what the last
    /// call had and more: the block and the length of the packet, or
    /// `WouldBlock` while it is not all there.
    pub(crate) fn parse(
        &mut self,
        input: &[u8],
        tz: Tz,
        compress: bool,
        revision: u64,
    ) -> Result<(Block, usize)> {
        if !self.active {
            let mut cursor = Cursor::new(input);
            cursor.read_uvarint()?;
            cursor.skip_string()?;
            let body = cursor.position() as usize;
            *self = PendingBlock {
                active: true,
                body,
                raw_end: body,
                ..PendingBlock::default()
            };
        }
        let result = if compress {
            self.parse_compressed(input, tz, revision)
        } else {
            self.parse_plain(input, tz, revision)
        };
        match result {
            Err(e) if e.is_would_block() => Err(e),
            done => {
                *self = PendingBlock::default();
                done
            }
        }
    }

    fn parse_plain(&mut self, input: &[u8], tz: Tz, revision: u64) -> Result<(Block, usize)> {
        let body = &input[self.body..];
        let measure = self.walk.walk(body, revision);
        if measure == Measure::Incomplete {
            return Err(would_block());
        }
        let (block, len) = load(body, tz, revision)?;
        check(&measure, len);
        Ok((block, self.body + len))
    }

    fn parse_compressed(&mut self, input: &[u8], tz: Tz, revision: u64) -> Result<(Block, usize)> {
        loop {
            let measure = if self.short == Some(self.decoded.len()) {
                Measure::Incomplete
            } else {
                self.walk.walk(&self.decoded, revision)
            };
            if measure == Measure::Incomplete {
                self.short = Some(self.decoded.len());
            }
            let attempt = match measure {
                Measure::Complete(_) => true,
                Measure::Unknown => self.tried != Some(self.decoded.len()),
                Measure::Incomplete => false,
            };
            if attempt {
                match load(&self.decoded, tz, revision) {
                    Ok((block, len)) => {
                        check(&measure, len);
                        return Ok((block, self.raw_end));
                    }
                    // A column the walk does not know may want more.
                    Err(e) if e.is_would_block() && measure == Measure::Unknown => {
                        self.tried = Some(self.decoded.len());
                    }
                    Err(e) => return Err(e),
                }
            }
            if !self.decompress_next(input)? {
                return Err(would_block());
            }
        }
    }

    /// Decompresses the next frame of the block once it is all there; the
    /// block wants more bytes, so the next bytes are a frame of it.
    fn decompress_next(&mut self, input: &[u8]) -> Result<bool> {
        let raw = &input[self.raw_end..];
        let Some(head) = raw.first_chunk::<FRAME_HEAD_SIZE>() else {
            return Ok(false);
        };
        // A header the frame reader rejects is an error now, not a wait.
        if raw.len() < frame_len(head)? {
            return Ok(false);
        }
        let mut cursor = Cursor::new(raw);
        let frame = decompress_buffer(&mut cursor, Vec::new())?;
        self.raw_end += cursor.position() as usize;
        self.decoded.extend_from_slice(&frame);
        Ok(true)
    }
}

/// The block at the start of `bytes` and its length.
fn load(bytes: &[u8], tz: Tz, revision: u64) -> Result<(Block, usize)> {
    let mut cursor = Cursor::new(bytes);
    let block = Block::raw_load(&mut cursor, tz, revision)?;
    Ok((block, cursor.position() as usize))
}

/// In the tests, a walk that said whole agrees with the parser.
fn check(measure: &Measure, len: usize) {
    if let Measure::Complete(walked) = measure {
        debug_assert_eq!(*walked, len, "the walk and the parser disagree");
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use crate::{binary::Encoder, types::Simple};

    /// A Data packet of `block` at `revision`, then a Pong.
    fn packet(block: &Block<Simple>, compress: bool, revision: u64) -> Vec<u8> {
        let mut encoder = Encoder::new();
        encoder.uvarint(1);
        encoder.string("");
        block.write(&mut encoder, compress, revision);
        encoder.write(4_u8);
        encoder.get_buffer()
    }

    #[test]
    fn test_a_packet_read_in_parts() {
        let strings: Vec<String> = (0..70_000).map(|i| format!("value {i}")).collect();
        let numbers: Vec<u64> = (0..70_000).collect();
        let block = Block::<Simple>::new()
            .column("s", strings)
            .column("n", numbers)
            .column("o", vec![Some(1_u8); 70_000]);
        for compress in [false, true] {
            for revision in [54491, 54492] {
                let bytes = packet(&block, compress, revision);
                let end = bytes.len() - 1;
                let mut pending = PendingBlock::default();
                // Every part short of the whole packet waits.
                let mut len = 0;
                while len < end {
                    let err = pending
                        .parse(&bytes[..len], Tz::UTC, compress, revision)
                        .expect_err("a packet not all there");
                    assert!(err.is_would_block(), "{compress} {revision} {len}: {err}");
                    len += 4099;
                }
                let (read, packet_len) =
                    pending.parse(&bytes, Tz::UTC, compress, revision).unwrap();
                assert_eq!(read, block, "{compress} {revision}");
                assert_eq!(packet_len, end, "{compress} {revision}");
                assert!(!pending.active);
            }
        }
    }

    #[test]
    fn test_a_bad_frame_header_is_an_error_at_once() {
        // A Data packet whose first frame has a method no reader knows and
        // no payload yet.
        let mut bytes = vec![1, 0];
        bytes.extend_from_slice(&[0; 16]);
        bytes.push(0x77);
        bytes.extend_from_slice(&1000_u32.to_le_bytes());
        bytes.extend_from_slice(&991_u32.to_le_bytes());
        let err = PendingBlock::default()
            .parse(&bytes, Tz::UTC, true, 54492)
            .expect_err("an unknown method");
        assert!(
            err.to_string().contains("unsupported compression method"),
            "{err}"
        );
    }

    #[test]
    fn test_corrupt_frame_is_an_error() {
        let block = Block::<Simple>::new().column("n", vec![1_u32, 2, 3]);
        let mut bytes = packet(&block, true, 54492);
        // The first byte of the checksum, after the packet type and name.
        bytes[2] ^= 0xff;
        let err = PendingBlock::default()
            .parse(&bytes, Tz::UTC, true, 54492)
            .expect_err("a corrupt frame");
        assert!(!err.is_would_block(), "{err}");
    }
}
