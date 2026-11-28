use std::{io, mem::MaybeUninit};

use crate::{
    errors::{DriverError, Error, Result},
    types::{StatBuffer, Unmarshal},
};

pub(crate) trait ReadEx {
    fn read_bytes(&mut self, rv: &mut [u8]) -> Result<()>;
    fn read_scalar<V>(&mut self) -> Result<V>
    where
        V: Copy + Unmarshal<V> + StatBuffer;
    fn read_string(&mut self) -> Result<String>;
    fn skip_string(&mut self) -> Result<()>;
    fn read_uvarint(&mut self) -> Result<u64>;
    /// Appends a string, read after its length, to `buffer`. On an error the
    /// buffer may hold part of it.
    fn read_str_onto(&mut self, buffer: &mut Vec<u8>) -> Result<()>;

    /// Whether String columns come as the end offsets of their rows, then
    /// all their bytes (`WITH_SIZE_STREAM`, revision 54492), instead of each
    /// string after its length.
    fn string_size_stream(&self) -> bool {
        false
    }

    /// Sets that and returns what it was. Only a [`ColumnReader`] keeps it; any
    /// other reader reads strings after their lengths.
    fn set_string_size_stream(&mut self, _on: bool) -> bool {
        false
    }
}

/// A reader of column data that knows the layout of its String columns.
pub(crate) struct ColumnReader<'a, R: ?Sized> {
    inner: &'a mut R,
    string_size_stream: bool,
}

impl<'a, R: ReadEx + ?Sized> ColumnReader<'a, R> {
    pub(crate) fn new(inner: &'a mut R, string_size_stream: bool) -> Self {
        ColumnReader {
            inner,
            string_size_stream,
        }
    }
}

impl<R: ReadEx + ?Sized> ReadEx for ColumnReader<'_, R> {
    fn read_bytes(&mut self, rv: &mut [u8]) -> Result<()> {
        self.inner.read_bytes(rv)
    }

    fn read_scalar<V>(&mut self) -> Result<V>
    where
        V: Copy + Unmarshal<V> + StatBuffer,
    {
        self.inner.read_scalar()
    }

    fn read_string(&mut self) -> Result<String> {
        self.inner.read_string()
    }

    fn skip_string(&mut self) -> Result<()> {
        self.inner.skip_string()
    }

    fn read_uvarint(&mut self) -> Result<u64> {
        self.inner.read_uvarint()
    }

    fn read_str_onto(&mut self, buffer: &mut Vec<u8>) -> Result<()> {
        self.inner.read_str_onto(buffer)
    }

    fn string_size_stream(&self) -> bool {
        self.string_size_stream
    }

    fn set_string_size_stream(&mut self, on: bool) -> bool {
        std::mem::replace(&mut self.string_size_stream, on)
    }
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
        let str_len = self.read_uvarint()? as usize;
        let mut buffer = vec![0_u8; str_len];
        self.read_bytes(buffer.as_mut())?;
        Ok(String::from_utf8(buffer)?)
    }

    fn skip_string(&mut self) -> Result<()> {
        let str_len = self.read_uvarint()? as usize;

        if str_len <= MAX_STACK_BUFFER_LEN {
            unsafe {
                let mut buffer: [MaybeUninit<u8>; MAX_STACK_BUFFER_LEN] =
                    MaybeUninit::uninit().assume_init();
                self.read_bytes(
                    &mut *(&mut buffer[..str_len] as *mut [MaybeUninit<u8>] as *mut [u8]),
                )?;
            }
        } else {
            let mut buffer = vec![0_u8; str_len];
            self.read_bytes(buffer.as_mut())?;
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

            x |= u64::from(b & 0x7f) << s;
            s += 7;

            i += 1;
        }
    }

    fn read_str_onto(&mut self, buffer: &mut Vec<u8>) -> Result<()> {
        let mut left = usize::try_from(self.read_uvarint()?)
            .map_err(|_| Error::Driver(DriverError::Overflow))?;
        // The buffer holds the strings before this one too.
        if left > isize::MAX as usize - buffer.len() {
            return Err(Error::Driver(DriverError::Overflow));
        }
        // Grown in parts as the bytes arrive, so that a corrupt length
        // cannot allocate memory that the data never fills.
        while left > 0 {
            let part = left.min(1 << 20);
            let start = buffer.len();
            buffer.resize(start + part, 0);
            self.read_bytes(&mut buffer[start..])?;
            left -= part;
        }
        Ok(())
    }
}

#[test]
fn test_read_uvarint() {
    use super::ReadEx;
    use std::io::Cursor;

    let bytes = [194_u8, 10];
    let mut cursor = Cursor::new(bytes);

    let actual = cursor.read_uvarint().unwrap();

    assert_eq!(actual, 1346)
}
