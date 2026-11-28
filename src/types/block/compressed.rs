use std::{
    io,
    io::Read,
    mem,
    os::raw::{c_char, c_int},
};

use byteorder::{LittleEndian, WriteBytesExt};
use clickhouse_rs_cityhash_sys::{city_hash_128, UInt128};
use lz4::liblz4::LZ4_decompress_safe;

use crate::{
    binary::ReadEx,
    errors::{Error, Result},
};

const DBMS_MAX_COMPRESSED_SIZE: u32 = 0x4000_0000; // 1GB

pub(crate) struct CompressedReader<'a, R> {
    reader: &'a mut R,
    cursor: io::Cursor<Vec<u8>>,
}

pub(crate) fn make<R>(reader: &mut R) -> CompressedReader<R> {
    CompressedReader {
        reader,
        cursor: io::Cursor::new(Vec::new()),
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
        let buffer = cursor.into_inner();

        let tmp = decompress_buffer(&mut self.reader, buffer)?;
        self.cursor = io::Cursor::new(tmp);
        Ok(())
    }
}

impl<'a, R> Read for CompressedReader<'a, R>
where
    R: Read + ReadEx,
{
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.is_empty() {
            self.fill()?;
        }

        self.cursor.read(buf)
    }
}

/// The checksum and header that start a frame: 16 bytes of CityHash128, the
/// method, and the compressed (header included) and decompressed sizes.
pub(crate) const FRAME_HEAD_SIZE: usize = 16 + 9;

/// The length of the frame that `head` starts, checksum and header
/// included, once its header passes the checks `decompress_buffer` makes.
pub(crate) fn frame_len(head: &[u8; FRAME_HEAD_SIZE]) -> Result<usize> {
    let compressed = u32::from_le_bytes(head[17..21].try_into().unwrap());
    check_header(head[16], compressed)?;
    Ok(16 + compressed as usize)
}

/// A frame of LZ4 (`0x82`) that holds at least its 9-byte header and at most
/// `DBMS_MAX_COMPRESSED_SIZE`.
fn check_header(method: u8, compressed: u32) -> Result<()> {
    if method != 0x82 {
        let message: String = format!("unsupported compression method {method}");
        return Err(raise_error(message));
    }
    if compressed > DBMS_MAX_COMPRESSED_SIZE {
        return Err(raise_error("compressed data too big".to_string()));
    }
    if compressed < 9 {
        return Err(raise_error(format!(
            "compressed frame of {compressed} bytes is smaller than its header"
        )));
    }
    Ok(())
}

pub(crate) fn decompress_buffer<R>(reader: &mut R, mut buffer: Vec<u8>) -> Result<Vec<u8>>
where
    R: ReadEx,
{
    let h = UInt128 {
        lo: reader.read_scalar()?,
        hi: reader.read_scalar()?,
    };

    let method: u8 = reader.read_scalar()?;
    let compressed: u32 = reader.read_scalar()?;
    let original: u32 = reader.read_scalar()?;
    check_header(method, compressed)?;

    buffer.resize(compressed as usize, 0_u8);
    {
        let mut cursor = io::Cursor::new(&mut buffer);
        cursor.write_u8(0x82)?;
        cursor.write_u32::<LittleEndian>(compressed)?;
        cursor.write_u32::<LittleEndian>(original)?;
    }
    reader.read_bytes(&mut buffer[9..])?;

    if h != city_hash_128(&buffer) {
        return Err(raise_error("data was corrupted".to_string()));
    }

    let data = vec![0_u8; original as usize];
    let status = unsafe {
        LZ4_decompress_safe(
            (buffer.as_mut_ptr() as *const c_char).add(9),
            data.as_ptr() as *mut c_char,
            (compressed - 9) as c_int,
            original as c_int,
        )
    };

    if status < 0 {
        return Err(raise_error("can't decompress data".to_string()));
    }

    Ok(data)
}

fn raise_error(message: String) -> Error {
    message.into()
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
        let actual = decompress_buffer(&mut cursor, Vec::new()).unwrap();

        assert_eq!(actual, expected);
    }
}
