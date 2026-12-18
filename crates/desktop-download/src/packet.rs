//! MTProto service traffic. No arbitrary request bytes cross the replay boundary.
use crate::{Error, PART, Result, policy::Net, tl, wire::decode};
use flate2::read::GzDecoder;
use grammers_mtproto::envelope::{Message, Session, Stamp};
use grammers_mtsender::ConnectionParams;
use std::io::Read;
use tl::{RemoteCall, Serializable};

pub(crate) const CUT: usize = 16_384 * 4;
pub(crate) const CONTAINER: u32 = 0x73f1f8dc;
pub(crate) const RPC: u32 = 0xf35c6d01;
const COMPRESSED: u32 = 0x3072cfa1;
const MAX_INNER: usize = 1024;
const MAX_EXPANDED: usize = 16 * 1024 * 1024;

pub(crate) enum ReadPart {
    Original(tl::functions::upload::GetFile),
    Cdn(tl::functions::upload::GetCdnFile),
}

pub(crate) enum Answer {
    Bytes(Vec<u8>),
    Redirect(tl::types::upload::FileCdnRedirect),
    Reupload(Vec<u8>),
}

fn init<Q: RemoteCall>(api_id: i32, query: Q, cdn: bool) -> Vec<u8> {
    // Construct the declaration once. System probing per 128 KiB is expensive.
    static PARAMS: std::sync::OnceLock<ConnectionParams> = std::sync::OnceLock::new();
    let p = PARAMS.get_or_init(ConnectionParams::default);
    tl::functions::InvokeWithLayer {
        layer: tl::LAYER,
        query: tl::functions::InitConnection {
            api_id,
            device_model: if cdn {
                "n/a".into()
            } else {
                p.device_model.clone()
            },
            system_version: if cdn {
                "n/a".into()
            } else {
                p.system_version.clone()
            },
            app_version: p.app_version.clone(),
            system_lang_code: p.system_lang_code.clone(),
            lang_pack: String::new(),
            lang_code: p.lang_code.clone(),
            proxy: None,
            params: None,
            query,
        },
    }
    .to_bytes()
}

impl ReadPart {
    pub fn source(location: tl::enums::InputFileLocation, offset: u64) -> Self {
        Self::Original(tl::functions::upload::GetFile {
            precise: false,
            cdn_supported: true,
            location,
            offset: offset as i64,
            limit: PART as i32,
        })
    }
    pub fn cdn(token: Vec<u8>, offset: u64) -> Self {
        Self::Cdn(tl::functions::upload::GetCdnFile {
            file_token: token,
            offset: offset as i64,
            limit: PART as i32,
        })
    }
    pub fn encode(&self, net: &Net, initialized: bool) -> Vec<u8> {
        let id = net.config.api_id;
        match self {
            Self::Original(q) if !initialized => init(id, q.clone(), false),
            Self::Cdn(q) if !initialized => init(id, q.clone(), true),
            Self::Original(q) => q.to_bytes(),
            Self::Cdn(q) => q.to_bytes(),
        }
    }
    pub fn parse(&self, data: &[u8]) -> Result<Answer> {
        use tl::enums::upload::{CdnFile, File};
        match self {
            Self::Original(_) => match decode::<File>(data)? {
                File::File(f) => Ok(Answer::Bytes(f.bytes)),
                File::CdnRedirect(r) => Ok(Answer::Redirect(r)),
            },
            Self::Cdn(_) => match decode::<CdnFile>(data)? {
                CdnFile::File(f) => Ok(Answer::Bytes(f.bytes)),
                CdnFile::ReuploadNeeded(r) => Ok(Answer::Reupload(r.request_token)),
            },
        }
    }
}

pub(crate) struct Outbound {
    pub stamp: Stamp,
    pub body: Vec<u8>,
}

pub(crate) fn batch(session: &mut Session, mut v: Vec<Outbound>, force: bool) -> Result<Outbound> {
    if v.is_empty() || v.len() > MAX_INNER {
        return Err(Error::Protocol);
    }
    if v.len() == 1 && !force {
        return Ok(v.pop().unwrap());
    }
    let stamp = session.allocate(false);
    let mut body = Vec::new();
    body.extend_from_slice(&CONTAINER.to_le_bytes());
    body.extend_from_slice(&(v.len() as i32).to_le_bytes());
    for part in v {
        if part.stamp.id >= stamp.id || part.body.starts_with(&CONTAINER.to_le_bytes()) {
            return Err(Error::Protocol);
        }
        body.extend_from_slice(&part.stamp.id.to_le_bytes());
        body.extend_from_slice(&part.stamp.seq.to_le_bytes());
        body.extend_from_slice(&(part.body.len() as i32).to_le_bytes());
        body.extend_from_slice(&part.body);
    }
    Ok(Outbound { stamp, body })
}

pub(crate) enum Event {
    Rpc(i64, Result<Vec<u8>>),
    Ack(Vec<i64>),
    Pong(i64, i64),
    Bad {
        target: i64,
        seq: i32,
        code: i32,
        salt: Option<i64>,
    },
    State(i64, Vec<u8>),
    All(Vec<i64>, Vec<u8>),
    Detail(Option<i64>, i64),
    New(i64, i64),
    Unknown,
}
pub(crate) struct Inbound {
    pub stamp: Stamp,
    pub event: Event,
}
fn read<const N: usize>(buf: &mut &[u8]) -> Result<[u8; N]> {
    let Some((x, tail)) = buf.split_at_checked(N) else {
        return Err(Error::BadFrame);
    };
    *buf = tail;
    Ok(x.try_into().unwrap())
}

fn inflate(compressed: &[u8], budget: &mut usize) -> Result<Vec<u8>> {
    let gz = decode::<Vec<u8>>(compressed)?;
    let mut output = Vec::new();
    GzDecoder::new(gz.as_slice())
        .take((*budget + 1) as u64)
        .read_to_end(&mut output)
        .map_err(|_| Error::BadFrame)?;
    if output.len() % 4 != 0 || output.len() > *budget {
        return Err(Error::BadFrame);
    }
    *budget -= output.len();
    Ok(output)
}
fn rpc(data: &[u8], budget: &mut usize) -> Result<Result<Vec<u8>>> {
    let expanded;
    let buf = if data.starts_with(&COMPRESSED.to_le_bytes()) {
        expanded = inflate(&data[4..], budget)?;
        expanded.as_slice()
    } else {
        data
    };
    if buf.len() < 4 {
        return Err(Error::BadFrame);
    }
    if buf.starts_with(&0x2144ca19u32.to_le_bytes()) {
        let tl::enums::RpcError::Error(e) = decode(buf)?;
        Ok(Err(Error::rpc(e.error_code, &e.error_message)))
    } else {
        Ok(Ok(buf.to_vec()))
    }
}

fn event(data: &[u8], budget: &mut usize) -> Result<Event> {
    use tl::enums::{
        BadMsgNotification, MsgDetailedInfo, MsgsAck, MsgsAllInfo, MsgsStateInfo, NewSession, Pong,
    };
    let mut buf = data;
    let id = u32::from_le_bytes(read(&mut buf)?);
    Ok(match id {
        RPC => Event::Rpc(i64::from_le_bytes(read(&mut buf)?), rpc(buf, budget)?),
        0x62d6b459 => {
            let MsgsAck::Ack(a) = decode(data)?;
            Event::Ack(a.msg_ids)
        }
        0x347773c5 => {
            let Pong::Pong(p) = decode(data)?;
            Event::Pong(p.msg_id, p.ping_id)
        }
        0xa7eff811 | 0xedab447b => match decode(data)? {
            BadMsgNotification::Notification(b) => Event::Bad {
                target: b.bad_msg_id,
                seq: b.bad_msg_seqno,
                code: b.error_code,
                salt: None,
            },
            BadMsgNotification::BadServerSalt(b) => Event::Bad {
                target: b.bad_msg_id,
                seq: b.bad_msg_seqno,
                code: b.error_code,
                salt: Some(b.new_server_salt),
            },
        },
        0x04deb57d => {
            let MsgsStateInfo::Info(s) = decode(data)?;
            Event::State(s.req_msg_id, s.info)
        }
        0x8cc0d131 => {
            let MsgsAllInfo::Info(s) = decode(data)?;
            Event::All(s.msg_ids, s.info)
        }
        0x276d3ec6 | 0x809db6df => match decode(data)? {
            MsgDetailedInfo::Info(d) => Event::Detail(Some(d.msg_id), d.answer_msg_id),
            MsgDetailedInfo::MsgNewDetailedInfo(d) => Event::Detail(None, d.answer_msg_id),
        },
        0x9ec20908 => {
            let NewSession::Created(s) = decode(data)?;
            Event::New(s.first_msg_id, s.server_salt)
        }
        CONTAINER | COMPRESSED => return Err(Error::BadFrame),
        _ => Event::Unknown,
    })
}

fn unpack_one(
    data: &[u8],
    stamp: Stamp,
    budget: &mut usize,
    container: bool,
    out: &mut Vec<Inbound>,
) -> Result<()> {
    let expanded;
    let mut buf = if data.starts_with(&COMPRESSED.to_le_bytes()) {
        expanded = inflate(&data[4..], budget)?;
        expanded.as_slice()
    } else {
        data
    };
    if !buf.starts_with(&CONTAINER.to_le_bytes()) {
        out.push(Inbound {
            stamp,
            event: event(buf, budget)?,
        });
        return Ok(());
    }
    if !container {
        return Err(Error::BadFrame);
    }
    buf = &buf[4..];
    let count = u32::from_le_bytes(read(&mut buf)?) as usize;
    if !(1..=MAX_INNER).contains(&count) {
        return Err(Error::BadFrame);
    }
    for _ in 0..count {
        let id = i64::from_le_bytes(read(&mut buf)?);
        let seq = i32::from_le_bytes(read(&mut buf)?);
        let len = u32::from_le_bytes(read(&mut buf)?) as usize;
        if seq < 0 || id <= 0 || id & 1 == 0 || id >= stamp.id || !len.is_multiple_of(4) || len < 4
        {
            return Err(Error::BadFrame);
        }
        let Some((body, rest)) = buf.split_at_checked(len) else {
            return Err(Error::BadFrame);
        };
        unpack_one(body, Stamp { id, seq }, budget, false, out)?;
        buf = rest;
    }
    if !buf.is_empty() {
        return Err(Error::BadFrame);
    }
    Ok(())
}

pub(crate) fn parse(message: &Message<'_>) -> Result<Vec<Inbound>> {
    let mut out = Vec::new();
    let mut budget = MAX_EXPANDED;
    unpack_one(message.body, message.stamp, &mut budget, true, &mut out)?;
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn replays_get_a_fresh_outer_stamp_and_no_nested_container() {
        let mut s = Session::new(1, 0).unwrap();
        let stamp = s.allocate(true);
        let req = Outbound {
            stamp,
            body: vec![1; 4],
        };
        let msg = batch(&mut s, vec![req], true).unwrap();
        assert!(msg.stamp.id > stamp.id);
        assert_eq!(msg.stamp.seq, 2);
        assert_eq!(msg.body[8..16], stamp.id.to_le_bytes());
        assert!(batch(&mut s, vec![msg], true).is_err());
    }
    #[test]
    fn validate_lengths_before_processing_any_service_message() {
        let mut data = CONTAINER.to_le_bytes().to_vec();
        data.extend_from_slice(&1i32.to_le_bytes());
        data.extend_from_slice(&1i64.to_le_bytes());
        data.extend_from_slice(&3i32.to_le_bytes());
        data.extend_from_slice(&8i32.to_le_bytes());
        data.extend_from_slice(&[1; 4]);
        let inspect = |d: &[u8]| {
            parse(&Message {
                stamp: Stamp { id: 9, seq: 0 },
                salt: 2,
                body: d,
            })
        };
        assert!(inspect(&data).is_err());
        data.extend_from_slice(&[0; 4]);
        assert_eq!(inspect(&data).unwrap().len(), 1);
        data[8] = 10;
        assert!(inspect(&data).is_err());
    }
    #[test]
    fn rpc_errors_are_not_file_replies() {
        let mut data = RPC.to_le_bytes().to_vec();
        data.extend_from_slice(&4i64.to_le_bytes());
        data.extend_from_slice(
            &tl::enums::RpcError::Error(tl::types::RpcError {
                error_code: 420,
                error_message: "FLOOD_WAIT_121".into(),
            })
            .to_bytes(),
        );
        let mut budget = 100;
        assert!(matches!(
            event(&data, &mut budget),
            Ok(Event::Rpc(4, Err(Error::Wait(121))))
        ));
    }
}
