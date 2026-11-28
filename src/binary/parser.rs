use std::io::{self, Read};

use chrono_tz::Tz;
use log::{trace, warn};

use crate::{
    binary::{protocol, ReadEx},
    client_info,
    errors::{DriverError, Error, Result, ServerError},
    io::transport::TransportInfo,
    types::{Block, Packet, ProfileInfo, Progress, ServerInfo, TableColumns},
};

/// The internal clickhouse response parser.
pub(crate) struct Parser<'i, T> {
    reader: T,
    info: &'i TransportInfo,
}

/// The parser can be used to parse clickhouse responses into values.  Generally
/// you normally do not use this directly as it's already done for you by
/// the client but in some more complex situations it might be useful to be
/// able to parse the clickhouse responses.
impl<'i, T: Read> Parser<'i, T> {
    /// Creates a new parser that parses the data behind the reader.  More
    /// than one value can be behind the reader in which case the parser can
    /// be invoked multiple times.  In other words: the stream does not have
    /// to be terminated.
    pub(crate) fn new(reader: T, info: &'i TransportInfo) -> Parser<T> {
        Self { reader, info }
    }

    /// Parses a single value out of the stream. If there are multiple
    /// values you can call this multiple times. If the reader is not yet
    /// ready this will block.
    #[cfg(test)]
    pub(crate) fn parse_packet(&mut self, revision: u64) -> Result<Packet<()>> {
        loop {
            if let Some(packet) = self.parse_next(revision)? {
                return Ok(packet);
            }
        }
    }

    /// Parses the next packet, or `None` for a Log or ProfileEvents packet:
    /// read and dropped, as nothing waits for them, so that the caller can let
    /// go of its bytes before the next packet is complete.
    pub(crate) fn parse_next(&mut self, revision: u64) -> Result<Option<Packet<()>>> {
        let packet = self.reader.read_uvarint()?;
        let packet = match packet {
            protocol::SERVER_HELLO => self.parse_server_info()?,
            protocol::SERVER_PONG => self.parse_pong(),
            protocol::SERVER_PROGRESS => self.parse_progress(revision)?,
            protocol::SERVER_PROFILE_INFO => self.parse_profile_info()?,
            protocol::SERVER_TABLE_COLUMNS => self.parse_table_columns()?,
            protocol::SERVER_EXCEPTION => self.parse_exception()?,
            protocol::SERVER_DATA | protocol::SERVER_TOTALS | protocol::SERVER_EXTREMES => {
                self.parse_block(revision)?
            }
            protocol::SERVER_LOG | protocol::SERVER_PROFILE_EVENTS => {
                self.skip_service_block(revision)?;
                return Ok(None);
            }
            protocol::SERVER_END_OF_STREAM => Packet::Eof(()),
            _ => return Err(Error::Driver(DriverError::UnknownPacket { packet })),
        };
        Ok(Some(packet))
    }

    fn parse_block(&mut self, revision: u64) -> Result<Packet<()>> {
        match self.info.timezone {
            None => Err(Error::Driver(DriverError::UnexpectedPacket)),
            Some(tz) => {
                self.reader.skip_string()?;
                let block = Block::load(&mut self.reader, tz, self.info.compress, revision)?;
                Ok(Packet::Block(block))
            }
        }
    }

    /// A Log or ProfileEvents block: never compressed at this revision.
    fn skip_service_block(&mut self, revision: u64) -> Result<()> {
        let tz = self.info.timezone.unwrap_or(Tz::UTC);
        self.reader.skip_string()?;
        Block::load(&mut self.reader, tz, false, revision)?;
        Ok(())
    }

    fn parse_server_info(&mut self) -> Result<Packet<()>> {
        let name = self.reader.read_string()?;
        let major_version = self.reader.read_uvarint()?;
        let minor_version = self.reader.read_uvarint()?;
        let revision = self.reader.read_uvarint()?;
        // The server writes the fields of the revision the client announced.
        let fields = client_info::negotiated(revision);

        let timezone = if fields >= protocol::DBMS_MIN_REVISION_WITH_SERVER_TIMEZONE {
            match self.reader.read_string()?.parse() {
                Ok(tz) => tz,
                Err(err) => return Err(io::Error::new(io::ErrorKind::Other, err).into()),
            }
        } else {
            Tz::UTC
        };

        let display_name = if fields >= protocol::DBMS_MIN_REVISION_WITH_SERVER_DISPLAY_NAME {
            self.reader.read_string()?
        } else {
            "".into()
        };

        let patch_version = if fields >= protocol::DBMS_MIN_REVISION_WITH_VERSION_PATCH {
            self.reader.read_uvarint()?
        } else {
            0
        };

        let server_info = ServerInfo {
            name,
            major_version,
            minor_version,
            revision,
            timezone,
            display_name,
            patch_version,
        };

        trace!("[hello]        <- {:?}", &server_info);
        Ok(Packet::Hello((), server_info))
    }

    fn parse_progress(&mut self, revision: u64) -> Result<Packet<()>> {
        let rows = self.reader.read_uvarint()?;
        let bytes = self.reader.read_uvarint()?;

        let total_rows = if revision >= protocol::DBMS_MIN_REVISION_WITH_TOTAL_ROWS_IN_PROGRESS {
            self.reader.read_uvarint()?
        } else {
            0
        };

        let (written_rows, written_bytes) =
            if revision >= protocol::DBMS_MIN_REVISION_WITH_CLIENT_WRITE_INFO {
                (self.reader.read_uvarint()?, self.reader.read_uvarint()?)
            } else {
                (0, 0)
            };

        let progress = Progress {
            rows,
            bytes,
            total_rows,
            written_rows,
            written_bytes,
        };

        trace!(
            "[process] <- Progress: rows={}, bytes={}, total rows={}, written_rows={}, write_bytes={}",
            progress.rows,
            progress.bytes,
            progress.total_rows,
            progress.written_rows,
            progress.written_bytes,
        );

        Ok(Packet::Progress(progress))
    }

    fn parse_profile_info(&mut self) -> Result<Packet<()>> {
        let info = Packet::ProfileInfo(ProfileInfo {
            rows: self.reader.read_uvarint()?,
            blocks: self.reader.read_uvarint()?,
            bytes: self.reader.read_uvarint()?,
            applied_limit: self.reader.read_scalar()?,
            rows_before_limit: self.reader.read_uvarint()?,
            calculated_rows_before_limit: self.reader.read_scalar()?,
        });

        trace!("profile_info: {:?}", info);
        Ok(info)
    }

    fn parse_table_columns(&mut self) -> Result<Packet<()>> {
        let table_columns = Packet::TableColumns(TableColumns {
            table_name: self.reader.read_string()?,
            columns: self.reader.read_string()?,
        });

        trace!("table_columns: {:?}", table_columns);
        Ok(table_columns)
    }

    fn parse_exception(&mut self) -> Result<Packet<()>> {
        let exception = ServerError {
            code: self.reader.read_scalar()?,
            name: self.reader.read_string()?,
            message: self.reader.read_string()?,
            stack_trace: self.reader.read_string()?,
        };

        warn!("server exception: {:?}", exception);
        Ok(Packet::Exception(exception))
    }

    fn parse_pong(&self) -> Packet<()> {
        trace!("[process]      <- pong");
        Packet::Pong(())
    }
}

#[cfg(test)]
mod test {
    use std::io::Cursor;

    use super::*;
    use crate::binary::Encoder;

    /// A ProfileEvents or Log packet: uvarint type, empty name, a block that
    /// is never compressed.
    fn service_packet(kind: u64) -> Vec<u8> {
        let block = Block::new()
            .column("name", vec!["SelectedRows"])
            .column("value", vec![7_i64]);
        let mut encoder = Encoder::new();
        encoder.uvarint(kind);
        encoder.string("");
        block.write(&mut encoder, false, client_info::CLICK_HOUSE_REVISION);
        encoder.get_buffer()
    }

    #[test]
    fn test_logs_and_profile_events_are_skipped() {
        let info = TransportInfo {
            timezone: Some(Tz::UTC),
            revision: client_info::CLICK_HOUSE_REVISION,
            // Data blocks are compressed; these are not.
            compress: true,
        };
        let mut bytes = service_packet(protocol::SERVER_PROFILE_EVENTS);
        bytes.extend(service_packet(protocol::SERVER_LOG));
        bytes.push(protocol::SERVER_PONG as u8);
        let packet = Parser::new(Cursor::new(&bytes[..]), &info).parse_packet(info.revision);
        assert!(matches!(packet, Ok(Packet::Pong(()))), "{packet:?}");

        // A service packet alone waits for the packet after it.
        let bytes = service_packet(protocol::SERVER_PROFILE_EVENTS);
        let packet = Parser::new(Cursor::new(&bytes[..]), &info).parse_packet(info.revision);
        assert!(packet.unwrap_err().is_would_block());
    }

    #[test]
    fn test_hello_fields_follow_the_announced_revision() {
        // A newer server writes the fields of the revision the client
        // announced: name, version, revision, time zone, display name, patch.
        let mut encoder = Encoder::new();
        encoder.uvarint(protocol::SERVER_HELLO);
        encoder.string("ClickHouse");
        encoder.uvarint(26);
        encoder.uvarint(11);
        encoder.uvarint(54498);
        encoder.string("Europe/Berlin");
        encoder.string("ram9");
        encoder.uvarint(3);
        encoder.uvarint(protocol::SERVER_PONG);
        let bytes = encoder.get_buffer();
        let mut cursor = Cursor::new(&bytes[..]);
        let info = TransportInfo {
            timezone: None,
            revision: 0,
            compress: false,
        };
        let hello = Parser::new(&mut cursor, &info).parse_packet(0).unwrap();
        let Packet::Hello((), server) = hello else {
            panic!("{hello:?}");
        };
        assert_eq!((server.revision, server.patch_version), (54498, 3));
        assert_eq!(server.display_name, "ram9");
        let next = Parser::new(&mut cursor, &info).parse_packet(0);
        assert!(matches!(next, Ok(Packet::Pong(()))), "{next:?}");
    }
}
