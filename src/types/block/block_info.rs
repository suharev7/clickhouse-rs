use crate::{
    binary::{Encoder, ReadEx},
    errors::{DriverError, Error, Result},
};

const BLOCK_INFO_OVERFLOWS: u64 = 1;
const BLOCK_INFO_BUCKET_NUM: u64 = 2;
/// The buckets of an aggregation that came out of order (54480); not used by
/// clients.
const BLOCK_INFO_OUT_OF_ORDER_BUCKETS: u64 = 3;
const END_FIELD: u64 = 0;

#[allow(dead_code)]
#[derive(Copy, Clone)]
pub struct BlockInfo {
    is_overflows: bool,
    bucket_num: i32,
}

impl Default for BlockInfo {
    fn default() -> Self {
        Self {
            is_overflows: false,
            bucket_num: -1,
        }
    }
}

impl BlockInfo {
    pub(crate) fn read<R: ReadEx>(reader: &mut R) -> Result<Self> {
        let mut block_info = BlockInfo::default();

        loop {
            match reader.read_uvarint()? {
                BLOCK_INFO_OVERFLOWS => block_info.is_overflows = reader.read_scalar()?,
                BLOCK_INFO_BUCKET_NUM => block_info.bucket_num = reader.read_scalar()?,
                // A count, then that many Int32.
                BLOCK_INFO_OUT_OF_ORDER_BUCKETS => {
                    for _ in 0..reader.read_uvarint()? {
                        let _bucket: i32 = reader.read_scalar()?;
                    }
                }
                END_FIELD => break,
                i => {
                    return Err(Error::Driver(DriverError::UnknownPacket { packet: i }));
                }
            }
        }

        Ok(block_info)
    }

    pub fn write(&self, encoder: &mut Encoder) {
        encoder.uvarint(BLOCK_INFO_OVERFLOWS);
        encoder.write(self.is_overflows);
        encoder.uvarint(BLOCK_INFO_BUCKET_NUM);
        encoder.write(self.bucket_num);
        encoder.uvarint(END_FIELD);
    }
}

#[cfg(test)]
mod test {
    use std::io::Cursor;

    use super::*;

    #[test]
    fn test_read_write_blockinfo() {
        let b1 = BlockInfo {
            is_overflows: true,
            bucket_num: 3,
        };

        let mut enc = Encoder::new();
        b1.write(&mut enc);

        let mut buf = Cursor::new(enc.get_buffer());
        let b2 = BlockInfo::read(&mut buf).expect("Failed to deserialize BlockInfo");

        assert_eq!(b1.is_overflows, b2.is_overflows);
        assert_eq!(b1.bucket_num, b2.bucket_num);
    }

    #[test]
    fn test_out_of_order_buckets_are_read_past() {
        // Field 1 false, field 2 -1, field 3 with buckets 4 and 7, the end.
        let mut enc = Encoder::new();
        enc.uvarint(BLOCK_INFO_OVERFLOWS);
        enc.write(false);
        enc.uvarint(BLOCK_INFO_BUCKET_NUM);
        enc.write(-1_i32);
        enc.uvarint(BLOCK_INFO_OUT_OF_ORDER_BUCKETS);
        enc.uvarint(2);
        enc.write(4_i32);
        enc.write(7_i32);
        enc.uvarint(END_FIELD);
        enc.uvarint(42);
        let mut buf = Cursor::new(enc.get_buffer());
        let info = BlockInfo::read(&mut buf).unwrap();
        assert_eq!(info.bucket_num, -1);
        assert_eq!(buf.read_uvarint().unwrap(), 42, "all of it is read");
    }
}
