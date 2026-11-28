use std::io;

use crate::{
    errors::{DriverError, Error, Result},
    types::{column::StringPool, StatBuffer, Unmarshal},
};

pub(crate) trait ReadEx {
    fn read_bytes(&mut self, rv: &mut [u8]) -> Result<()>;
    fn read_scalar<V>(&mut self) -> Result<V>
    where
        V: Copy + Unmarshal<V> + StatBuffer;
    fn read_string(&mut self) -> Result<String>;
    fn skip_string(&mut self) -> Result<()>;
    fn read_uvarint(&mut self) -> Result<u64>;
    fn read_str_into_buffer(&mut self, pool: &mut StringPool) -> Result<()>;
}

const MAX_STACK_BUFFER_LEN: usize = 1024;

impl<T> ReadEx for T
where
    T: io::Read,
{
    fn read_bytes(&mut self, rv: &mut [u8]) -> Result<()> {
        let mut i = 0;
        while i < rv.len() {
            let res_nread = {
                let buf = &mut rv[i..];
                self.read(buf)
            };
            match res_nread {
                Ok(0) => {
                    let ret = io::Error::new(io::ErrorKind::WouldBlock, "would block");
                    return Err(ret.into());
                }
                Ok(nread) => i += nread,
                Err(e) => return Err(From::from(e)),
            }
        }
        Ok(())
    }

    fn read_scalar<V>(&mut self) -> Result<V>
    where
        V: Copy + Unmarshal<V> + StatBuffer,
    {
        let mut buffer = V::buffer();
        self.read_bytes(buffer.as_mut())?;
        Ok(V::unmarshal(buffer.as_ref()))
    }

    fn read_string(&mut self) -> Result<String> {
        let str_len = read_len(self)?;
        let buffer = read_vec(self, str_len)?;
        Ok(String::from_utf8(buffer)?)
    }

    fn skip_string(&mut self) -> Result<()> {
        // Drained through a fixed buffer: nothing is allocated for it.
        let mut left = read_len(self)?;
        let mut buffer = [0_u8; MAX_STACK_BUFFER_LEN];
        while left > 0 {
            let part = left.min(MAX_STACK_BUFFER_LEN);
            self.read_bytes(&mut buffer[..part])?;
            left -= part;
        }
        Ok(())
    }

    fn read_uvarint(&mut self) -> Result<u64> {
        let mut x = 0_u64;
        let mut s = 0_u32;
        let mut i = 0_usize;
        loop {
            let b: u8 = self.read_scalar()?;

            if b < 0x80 {
                if i > 9 || i == 9 && b > 1 {
                    return Err(Error::Driver(DriverError::Overflow));
                }
                return Ok(x | (u64::from(b) << s));
            }
            // The tenth byte is the last one a u64 has.
            if i == 9 {
                return Err(Error::Driver(DriverError::Overflow));
            }

            x |= u64::from(b & 0x7f) << s;
            s += 7;

            i += 1;
        }
    }

    fn read_str_into_buffer(&mut self, pool: &mut StringPool) -> Result<()> {
        let str_len = read_len(self)?;
        if str_len <= MAX_EAGER_LEN {
            let buffer = pool.allocate(str_len);
            return self.read_bytes(buffer);
        }
        // A long string goes into the pool once its bytes are all there.
        let bytes = read_vec(self, str_len)?;
        pool.allocate(str_len).copy_from_slice(&bytes);
        Ok(())
    }
}

/// Strings up to this length are read into a buffer of their length at once;
/// a longer one grows as its bytes arrive, so a corrupt length cannot
/// allocate memory that the data never fills.
const MAX_EAGER_LEN: usize = 1 << 20;

/// A length as the server sends it, which must fit in memory addresses.
fn read_len<R: ReadEx + ?Sized>(reader: &mut R) -> Result<usize> {
    usize::try_from(reader.read_uvarint()?).map_err(|_| Error::Driver(DriverError::Overflow))
}

/// `len` bytes, read in parts past `MAX_EAGER_LEN`.
fn read_vec<R: ReadEx + ?Sized>(reader: &mut R, len: usize) -> Result<Vec<u8>> {
    if len <= MAX_EAGER_LEN {
        let mut buffer = vec![0_u8; len];
        reader.read_bytes(&mut buffer)?;
        return Ok(buffer);
    }
    let mut buffer = Vec::new();
    let mut part = vec![0_u8; MAX_EAGER_LEN];
    while buffer.len() < len {
        let size = (len - buffer.len()).min(MAX_EAGER_LEN);
        reader.read_bytes(&mut part[..size])?;
        buffer.extend_from_slice(&part[..size]);
    }
    Ok(buffer)
}

#[cfg(test)]
mod test {
    use std::io::{Cursor, Read};

    use super::*;
    use crate::binary::Encoder;

    #[test]
    fn test_read_uvarint() {
        let bytes = [194_u8, 10];
        let mut cursor = Cursor::new(bytes);

        let actual = cursor.read_uvarint().unwrap();

        assert_eq!(actual, 1346)
    }

    #[test]
    fn test_a_varint_longer_than_ten_bytes_is_an_error() {
        let mut cursor = Cursor::new([0xff_u8; 11]);
        let err = cursor.read_uvarint().unwrap_err();
        assert!(matches!(err, Error::Driver(DriverError::Overflow)), "{err}");
        // The largest value takes ten bytes.
        let mut encoder = Encoder::new();
        encoder.uvarint(u64::MAX);
        let bytes = encoder.get_buffer();
        assert_eq!(bytes.len(), 10);
        assert_eq!(Cursor::new(bytes).read_uvarint().unwrap(), u64::MAX);
    }

    /// A declared length of `len` followed by `data`.
    fn declared(len: u64, data: &[u8]) -> Vec<u8> {
        let mut encoder = Encoder::new();
        encoder.uvarint(len);
        encoder.write_bytes(data);
        encoder.get_buffer()
    }

    #[test]
    fn test_huge_lengths_wait_for_their_bytes() {
        // A length no data fills waits for more bytes instead of allocating it.
        let bytes = declared(1 << 30, b"only a few bytes");
        assert!(Cursor::new(&bytes)
            .read_string()
            .unwrap_err()
            .is_would_block());
        assert!(Cursor::new(&bytes)
            .skip_string()
            .unwrap_err()
            .is_would_block());
        let mut pool = StringPool::with_capacity(1);
        let err = Cursor::new(&bytes)
            .read_str_into_buffer(&mut pool)
            .unwrap_err();
        assert!(err.is_would_block());
        assert_eq!(pool.len(), 0, "nothing is added before the bytes are there");

        // Long strings that are there are read whole.
        let long = vec![b'x'; MAX_EAGER_LEN * 2 + 3];
        let bytes = declared(long.len() as u64, &long);
        assert_eq!(Cursor::new(&bytes).read_string().unwrap().len(), long.len());
        let mut cursor = Cursor::new(&bytes);
        cursor.skip_string().unwrap();
        assert_eq!(
            cursor.read(&mut [0_u8; 1]).unwrap(),
            0,
            "all of it is skipped"
        );
        let mut pool = StringPool::with_capacity(1);
        Cursor::new(&bytes).read_str_into_buffer(&mut pool).unwrap();
        assert_eq!(pool.get(0), &long[..]);
    }
}
