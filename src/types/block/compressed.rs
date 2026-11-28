use std::{io, io::Read, mem};

use crate::{binary::ReadEx, errors::Result, types::block::compression::decompress_frame};

pub(crate) struct CompressedReader<'a, R> {
    reader: &'a mut R,
    cursor: io::Cursor<Vec<u8>>,
    scratch: Vec<u8>,
}

pub(crate) fn make<R>(reader: &mut R) -> CompressedReader<R> {
    CompressedReader {
        reader,
        cursor: io::Cursor::new(Vec::new()),
        scratch: Vec::new(),
    }
}

impl<'a, R> CompressedReader<'a, R>
where
    R: Read + ReadEx,
{
    fn is_empty(&self) -> bool {
        let len = self.cursor.get_ref().len();
        let pos = self.cursor.position() as usize;
        len == pos
    }

    fn fill(&mut self) -> Result<()> {
        let cursor = mem::replace(&mut self.cursor, io::Cursor::new(Vec::new()));
        let mut buffer = cursor.into_inner();

        decompress_frame(&mut self.reader, &mut self.scratch, &mut buffer)?;
        self.cursor = io::Cursor::new(buffer);
        Ok(())
    }
}

impl<'a, R> Read for CompressedReader<'a, R>
where
    R: Read + ReadEx,
{
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        // A frame may decode to nothing; returning 0 here would read as the
        // end of the input, so go on to the next frame.
        while self.is_empty() {
            self.fill()?;
        }

        self.cursor.read(buf)
    }
}

#[cfg(test)]
mod test {
    use super::*;

    #[test]
    fn test_decompress() {
        let expected = [
            1u8, 0, 2, 255, 255, 255, 255, 0, 1, 1, 1, 115, 6, 83, 116, 114, 105, 110, 103, 3, 97,
            98, 99,
        ];

        let source = [
            245_u8, 5, 222, 235, 225, 158, 59, 108, 225, 31, 65, 215, 66, 66, 36, 92, 130, 34, 0,
            0, 0, 23, 0, 0, 0, 240, 8, 1, 0, 2, 255, 255, 255, 255, 0, 1, 1, 1, 115, 6, 83, 116,
            114, 105, 110, 103, 3, 97, 98, 99,
        ];

        let mut cursor = io::Cursor::new(&source[..]);
        let mut reader = make(&mut cursor);
        let mut actual = vec![0_u8; expected.len()];
        reader.read_exact(&mut actual).unwrap();
        assert_eq!(actual, expected);
    }

    #[test]
    fn test_empty_frame_is_skipped() {
        use crate::types::block::compression::{compress, Compression, DEFAULT_ZSTD_LEVEL};

        let mut source = Vec::new();
        compress(Compression::Zstd, DEFAULT_ZSTD_LEVEL, b"", &mut source).unwrap();
        compress(Compression::Lz4, DEFAULT_ZSTD_LEVEL, b"abc", &mut source).unwrap();

        let mut cursor = io::Cursor::new(&source[..]);
        let mut reader = make(&mut cursor);
        let mut actual = [0_u8; 3];
        reader.read_exact(&mut actual).unwrap();
        assert_eq!(&actual, b"abc");
    }
}
