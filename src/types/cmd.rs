use std::time::{SystemTime, UNIX_EPOCH};

use log::trace;

use crate::{
    binary::{protocol, Encoder},
    client_info,
    errors::Result,
    types::{Context, Options, Query, SettingType, Simple},
    Block,
};

/// Represents Clickhouse commands.
pub(crate) enum Cmd {
    Hello(Context),
    /// Sent after the server's Hello at this negotiated revision, not answered.
    Addendum(u64),
    Ping,
    SendQuery(Query, Context),
    SendData(Block, Context),
    Union(Box<Cmd>, Box<Cmd>),
    Cancel,
}

impl Cmd {
    /// Returns the packed command as a byte vector.
    #[inline(always)]
    pub(crate) fn get_packed_command(&self) -> Result<Vec<u8>> {
        encode_command(self)
    }
}

#[derive(Debug, PartialOrd, PartialEq)]
enum SettingsBinaryFormat {
    Old,
    Strings,
}

fn encode_command(cmd: &Cmd) -> Result<Vec<u8>> {
    match cmd {
        Cmd::Hello(context) => encode_hello(context),
        Cmd::Addendum(revision) => Ok(encode_addendum(*revision)),
        Cmd::Ping => Ok(encode_ping()),
        Cmd::SendQuery(query, context) => encode_query(query, context),
        Cmd::SendData(block, context) => encode_data(block, context),
        Cmd::Union(first, second) => encode_union(first.as_ref(), second.as_ref()),
        Cmd::Cancel => Ok(encode_cancel()),
    }
}

fn encode_hello(context: &Context) -> Result<Vec<u8>> {
    trace!("[hello]        -> {}", client_info::description());

    let mut encoder = Encoder::new();
    encoder.uvarint(protocol::CLIENT_HELLO);
    client_info::write(&mut encoder);

    let options = context.options.get()?;

    encoder.string(&options.database);
    encoder.string(&options.username);
    encoder.string(&options.password);

    Ok(encoder.get_buffer())
}

fn encode_ping() -> Vec<u8> {
    trace!("[ping]         -> ping");

    let mut encoder = Encoder::new();
    encoder.uvarint(protocol::CLIENT_PING);
    encoder.get_buffer()
}

fn encode_cancel() -> Vec<u8> {
    trace!("[cancel]");

    let mut encoder = Encoder::new();
    encoder.uvarint(protocol::CLIENT_CANCEL);
    encoder.get_buffer()
}

fn encode_query(query: &Query, context: &Context) -> Result<Vec<u8>> {
    trace!("[send query] {}", query.get_sql());

    // The fields of ClientInfo::write and Connection::sendQuery, by revision.
    let revision = client_info::negotiated(context.server_info.revision);
    let mut encoder = Encoder::new();
    encoder.uvarint(protocol::CLIENT_QUERY);
    encoder.string("");

    {
        let hostname = &context.hostname;
        encoder.uvarint(1); // query kind: initial
        encoder.string(""); // initial user
        encoder.string(query.get_id()); // initial query id
        encoder.string("[::ffff:127.0.0.1]:0"); // initial address
        if revision >= protocol::DBMS_MIN_PROTOCOL_VERSION_WITH_INITIAL_QUERY_START_TIME {
            encoder.write(start_time_microseconds());
        }
        encoder.uvarint(1); // interface: TCP
        encoder.string(hostname); // OS user
        encoder.string(hostname); // client host name
    }
    client_info::write(&mut encoder);

    if revision >= protocol::DBMS_MIN_REVISION_WITH_QUOTA_KEY_IN_CLIENT_INFO {
        encoder.string("");
    }

    if revision >= protocol::DBMS_MIN_PROTOCOL_VERSION_WITH_DISTRIBUTED_DEPTH {
        encoder.uvarint(0);
    }

    if revision >= protocol::DBMS_MIN_REVISION_WITH_VERSION_PATCH {
        encoder.uvarint(0);
    }

    if revision >= protocol::DBMS_MIN_REVISION_WITH_OPENTELEMETRY {
        encoder.write(0_u8); // no trace context
    }

    if revision >= protocol::DBMS_MIN_REVISION_WITH_PARALLEL_REPLICAS {
        encoder.uvarint(0); // collaborate with the initiator
        encoder.uvarint(0); // count of participating replicas
        encoder.uvarint(0); // number of the current replica
    }

    if revision >= protocol::DBMS_MIN_REVISION_WITH_QUERY_AND_LINE_NUMBERS {
        encoder.uvarint(0); // number of the query in a script
        encoder.uvarint(0); // its line
    }

    if revision >= protocol::DBMS_MIN_REVISON_WITH_JWT_IN_INTERSERVER {
        encoder.write(0_u8); // no JWT
    }

    if revision >= protocol::DBMS_MIN_REVISION_WITH_CLIENT_AGENT_IN_CLIENT_INFO {
        encoder.string(""); // no client agent
    }

    if revision >= protocol::DBMS_MIN_PROTOCOL_VERSION_WITH_INTERNAL_QUERY_FLAG {
        encoder.write(0_u8); // not a query the server runs for itself
    }

    if revision >= protocol::DBMS_MIN_PROTOCOL_VERSION_WITH_INTERSERVER_CURRENT_ROLES {
        encoder.write(0_u8); // no current roles
    }

    let options = context.options.get()?;

    let settings_format =
        if revision >= protocol::DBMS_MIN_REVISION_WITH_SETTINGS_SERIALIZED_AS_STRINGS {
            SettingsBinaryFormat::Strings
        } else {
            SettingsBinaryFormat::Old
        };

    serialize_settings(&mut encoder, &options, settings_format);

    if revision >= protocol::DBMS_MIN_PROTOCOL_VERSION_WITH_INTERSERVER_EXTERNALLY_GRANTED_ROLES {
        encoder.string(""); // no roles granted by another server
    }

    if revision >= protocol::DBMS_MIN_REVISION_WITH_INTERSERVER_SECRET {
        encoder.string(""); // no cluster secret: not a query between servers
    }

    encoder.uvarint(protocol::STATE_COMPLETE);

    encoder.uvarint(if options.compression {
        protocol::COMPRESS_ENABLE
    } else {
        protocol::COMPRESS_DISABLE
    });

    encoder.string(query.get_sql());

    if revision >= protocol::DBMS_MIN_PROTOCOL_VERSION_WITH_PARAMETERS {
        encoder.string(""); // end of the query parameters
    }

    Block::<Simple>::default().send_data(&mut encoder, options.compression, revision);

    Ok(encoder.get_buffer())
}

/// The start of an initial query in microseconds since the epoch, as
/// clickhouse-client sends it.
fn start_time_microseconds() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| since.as_micros() as i64)
}

/// The addendum a client sends right after the server's Hello: the quota key
/// and, from 54470, the framing it sends and takes: never chunked.
fn encode_addendum(revision: u64) -> Vec<u8> {
    trace!("[addendum]     -> quota key");

    let mut encoder = Encoder::new();
    encoder.string("");
    if revision >= protocol::DBMS_MIN_PROTOCOL_VERSION_WITH_CHUNKED_PACKETS {
        encoder.string("notchunked");
        encoder.string("notchunked");
    }
    // This client takes no part in the parallel replicas protocol.
    if revision >= protocol::DBMS_MIN_REVISION_WITH_VERSIONED_PARALLEL_REPLICAS_PROTOCOL {
        encoder.uvarint(0);
    }
    encoder.get_buffer()
}

fn serialize_settings(encoder: &mut Encoder, options: &Options, format: SettingsBinaryFormat) {
    if format < SettingsBinaryFormat::Strings {
        for (name, value) in &options.settings {
            encoder.string(name);
            match &value.value {
                SettingType::String(val) => encoder.string(val),
                // Bool and UInt64 is the same
                SettingType::Bool(val) => encoder.uvarint((val == &true) as u64),
                // Float is written in string representation
                SettingType::Float64(val) => encoder.string(val.to_string()),
                SettingType::UInt64(val) => encoder.uvarint(*val),
            }
        }
    } else {
        for (name, value) in &options.settings {
            encoder.string(name);
            encoder.write(value.is_important);
            encoder.string(value.to_string());
        }
    }

    encoder.string(""); // end of settings marker
}

fn encode_data(block: &Block, context: &Context) -> Result<Vec<u8>> {
    let mut encoder = Encoder::new();
    let options = context.options.get()?;
    let revision = client_info::negotiated(context.server_info.revision);
    block.send_data(&mut encoder, options.compression, revision);
    Ok(encoder.get_buffer())
}

fn encode_union(first: &Cmd, second: &Cmd) -> Result<Vec<u8>> {
    let mut result = encode_command(first)?;
    result.extend((encode_command(second)?).iter());
    Ok(result)
}
