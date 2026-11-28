use crate::{
    binary,
    types::{Marshal, StatBuffer},
};

const MAX_VARINT_LEN64: usize = 10;

#[derive(Default)]
pub struct Encoder {
    buffer: Vec<u8>,
    /// Whether String columns are written as the end offsets of their rows,
    /// then all their bytes (revision 54492), instead of each string after
    /// its length.
    string_size_stream: bool,
    /// Whether Dynamic columns are written with the first version of their
    /// structure, for servers before revision 54473.
    dynamic_v1: bool,
}

impl Encoder {
    pub fn new() -> Self {
        Encoder::default()
    }

    pub(crate) fn string_size_stream(&self) -> bool {
        self.string_size_stream
    }

    /// Sets the layout of String columns and returns what it was.
    pub(crate) fn set_string_size_stream(&mut self, on: bool) -> bool {
        std::mem::replace(&mut self.string_size_stream, on)
    }

    pub(crate) fn buffer_mut(&mut self) -> &mut Vec<u8> {
        &mut self.buffer
    }

    pub(crate) fn dynamic_v1(&self) -> bool {
        self.dynamic_v1
    }

    /// Sets the version of the structure of Dynamic columns and returns what
    /// it was.
    pub(crate) fn set_dynamic_v1(&mut self, on: bool) -> bool {
        std::mem::replace(&mut self.dynamic_v1, on)
    }

    pub fn uvarint(&mut self, v: u64) {
        let mut scratch = [0u8; MAX_VARINT_LEN64];
        let ln = binary::put_uvarint(&mut scratch[..], v);
        self.write_bytes(&scratch[..ln]);
    }

    pub fn string(&mut self, text: impl AsRef<str>) {
        let bytes = text.as_ref().as_bytes();
        self.byte_string(bytes);
    }

    pub fn byte_string(&mut self, source: impl AsRef<[u8]>) {
        self.uvarint(source.as_ref().len() as u64);
        self.write_bytes(source.as_ref());
    }

    pub fn write<T>(&mut self, value: T)
    where
        T: Copy + Marshal + StatBuffer,
    {
        let mut buffer = T::buffer();
        value.marshal(buffer.as_mut());
        self.write_bytes(buffer.as_ref());
    }

    pub fn write_bytes(&mut self, b: &[u8]) {
        self.buffer.extend_from_slice(b);
    }

    pub fn get_buffer(self) -> Vec<u8> {
        self.buffer
    }

    pub fn get_buffer_ref(&self) -> &[u8] {
        self.buffer.as_ref()
    }
}
