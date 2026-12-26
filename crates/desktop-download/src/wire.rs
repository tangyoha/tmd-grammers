//! One TCP stream owns every byte of its obfuscation state, including incomplete frames.
use crate::{Error, Result, policy::Net, tl};
use futures_util::{StreamExt, stream::FuturesUnordered};
use grammers_mtproto::{
    DequeBuffer, authentication as auth,
    envelope::Session,
    transport::{Abridged, Error as TransportError, Obfuscated, Transport},
};
use grammers_mtsender::{ServerAddr, connect_stream};
use std::{net::SocketAddr, sync::atomic::Ordering::Relaxed, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    time::{Instant, sleep_until, timeout},
};

#[derive(Debug, Clone, Copy, Hash, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Zone {
    Regular(i32),
    Media(i32),
    Cdn(i32),
}
impl Zone {
    pub fn id(self) -> i32 {
        match self {
            Self::Regular(n) | Self::Media(n) | Self::Cdn(n) => n,
        }
    }
    pub fn signed(self) -> i16 {
        let n = self.id() as i16;
        if matches!(self, Self::Media(_)) {
            -n
        } else {
            n
        }
    }
}
#[derive(Clone)]
pub(crate) struct Route {
    pub zone: Zone,
    pub endpoints: Vec<SocketAddr>,
}
impl Route {
    pub fn choose(options: &[tl::enums::DcOption], requested: Zone, net: &Net) -> Result<Self> {
        if !(1..=i16::MAX as i32).contains(&requested.id()) {
            return Err(Error::Route);
        }
        let mut choices = Vec::new();
        for tl::enums::DcOption::Option(o) in options {
            if o.id != requested.id()
                || o.cdn != matches!(requested, Zone::Cdn(_))
                || (o.ipv6 && !net.config.ipv6)
                || o.secret.as_ref().is_some_and(|s| !s.is_empty())
                || o.media_only && !matches!(requested, Zone::Media(_))
            {
                continue;
            }
            let (Ok(ip), Ok(port)) = (
                o.ip_address.parse::<std::net::IpAddr>(),
                u16::try_from(o.port),
            ) else {
                continue;
            };
            if port == 0 || ip.is_ipv6() != o.ipv6 || ip.is_unspecified() || ip.is_multicast() {
                continue;
            }
            choices.push((SocketAddr::new(ip, port), o.media_only, o.r#static));
        }
        let media = choices.iter().any(|(_, m, _)| *m);
        let zone = match requested {
            Zone::Media(n) if !media => Zone::Regular(n),
            z => z,
        };
        let mut endpoints = Vec::new();
        for v6 in [false, true] {
            let mut family: Vec<_> = choices
                .iter()
                .copied()
                .filter(|(ip, _, _)| ip.is_ipv6() == v6)
                .collect();
            if media {
                family.retain(|(_, m, _)| *m);
            }
            if net.config.proxy.is_some() && family.iter().any(|(_, _, s)| *s) {
                family.retain(|(_, _, s)| *s);
            }
            for (addr, _, _) in family {
                if !endpoints.contains(&addr) {
                    endpoints.push(addr);
                }
            }
        }
        if endpoints.is_empty() {
            return Err(Error::Route);
        }
        Ok(Self { zone, endpoints })
    }
    pub async fn connect(&self, net: &Net, budget: Duration) -> Result<Wire> {
        self.dial(net, budget, false).await
    }
    /// The probe also asks the first question of a key exchange, so the caller
    /// can continue from `Wire::opening` instead of asking it again.
    pub async fn connect_for_key(&self, net: &Net, budget: Duration) -> Result<Wire> {
        self.dial(net, budget, true).await
    }
    async fn dial(&self, net: &Net, budget: Duration, for_key: bool) -> Result<Wire> {
        loop {
            net.wait().await?;
            match self.race(net, budget, for_key).await {
                Err(Error::Paused) => continue,
                Err(Error::ConnectTimeout) if !net.ready()? => continue,
                result => return result,
            }
        }
    }
    async fn race(&self, net: &Net, budget: Duration, for_key: bool) -> Result<Wire> {
        let mut race = FuturesUnordered::new();
        for &endpoint in &self.endpoints {
            race.push(async move {
                let addr = match &net.config.proxy {
                    Some(proxy) => ServerAddr::Proxied {
                        address: endpoint,
                        proxy: proxy.clone(),
                    },
                    None => ServerAddr::Tcp { address: endpoint },
                };
                let r = Wire::probe(&addr, self.zone, net, for_key).await;
                (endpoint.is_ipv4(), r)
            });
        }
        let mut high = self.endpoints.iter().filter(|e| e.is_ipv4()).count();
        let started = Instant::now();
        let mut deadline = started + budget;
        let mut spare = None;
        let mut last = Error::Io;
        while !race.is_empty() {
            tokio::select! {
                _=sleep_until(deadline)=>{last=Error::ConnectTimeout;break}
                Some((preferred,result))=race.next()=>{
                    high-=usize::from(preferred);
                    if result.is_ok() && spare.is_none() {
                        net.dialed(self.zone.id(), started.elapsed());
                    }
                    match result {
                        Ok(w) if preferred || high==0 =>return Ok(w),
                        Ok(w) if spare.is_none()=>{
                            spare=Some(w);
                            deadline=Instant::now()+Duration::from_secs(2);
                        }
                        Ok(_)=>(),
                        Err(e @ (Error::Paused|Error::Limit(_)|Error::Route|Error::Host(_)))=>return Err(e),
                        Err(e)=>last=e,
                    }
                    if high==0 && spare.is_some(){break}
                }
            }
        }
        spare.ok_or(last)
    }
}

type Frame = Obfuscated<Abridged>;
pub(crate) struct Wire {
    io: TcpStream,
    codec: Frame,
    received: Vec<u8>,
    pub plain_clock: Session,
    /// The answered first step of a key exchange. See `Route::connect_for_key`.
    pub opening: Option<(auth::Step1, tl::enums::ResPq)>,
}

pub(crate) fn decode<T: tl::Deserializable>(data: &[u8]) -> Result<T> {
    let mut c = tl::Cursor::from_slice(data);
    let val = T::deserialize(&mut c).map_err(|_| Error::BadFrame)?;
    if c.pos() != data.len() {
        return Err(Error::BadFrame);
    }
    Ok(val)
}

fn plain_body(buf: &[u8]) -> Result<&[u8]> {
    if buf.len() < 24 || buf[..8] != [0; 8] || buf[8] & 3 != 1 {
        return Err(Error::BadFrame);
    }
    let n = u32::from_le_bytes(buf[16..20].try_into().unwrap()) as usize;
    if n < 4 || !n.is_multiple_of(4) || n > buf.len() - 20 {
        return Err(Error::BadFrame);
    }
    Ok(&buf[20..20 + n])
}

impl Wire {
    async fn probe(addr: &ServerAddr, zone: Zone, net: &Net, for_key: bool) -> Result<Self> {
        if !net.ready()? {
            return Err(Error::Paused);
        }
        let t = Instant::now();
        let stats = &net.stats;
        stats.probes.fetch_add(1, Relaxed);
        let io = connect_stream(addr).await.map_err(|_| Error::Io)?;
        let socket = Instant::now();
        net.first(&stats.first_probe_socket_ms);
        stats.probe_socket_ready.fetch_add(1, Relaxed);
        stats
            .probe_socket_ms
            .fetch_add(socket.duration_since(t).as_millis() as u64, Relaxed);
        let mut w = Self {
            io,
            codec: Obfuscated::for_dc(Abridged::new(), zone.signed()),
            received: Vec::new(),
            plain_clock: Session::new(0, 0).map_err(|_| Error::Auth)?,
            opening: None,
        };
        let (query, step) = auth::step1().map_err(|_| Error::Auth)?;
        let nonce = query.nonce;
        let answer = if for_key {
            w.plain(&query, net).await?
        } else {
            w.plain(&tl::functions::ReqPq { nonce }, net).await?
        };
        let tl::enums::ResPq::Pq(pq) = &answer;
        if pq.nonce != nonce {
            return Err(Error::BadFrame);
        }
        w.opening = for_key.then_some((step, answer));
        let now = Instant::now();
        let duration = now.duration_since(t).as_millis() as u64;
        stats.probe_successes.fetch_add(1, Relaxed);
        stats
            .probe_handshake_ms
            .fetch_add(now.duration_since(socket).as_millis() as u64, Relaxed);
        stats.last_probe_ms.fetch_max(net.elapsed_ms(), Relaxed);
        stats.peak_probe_ms.fetch_max(duration, Relaxed);
        stats.last_probe_duration_ms.store(duration, Relaxed);
        match zone {
            Zone::Regular(_) => net.first(&stats.first_regular_probe_ms),
            Zone::Media(_) => net.first(&stats.first_media_probe_ms),
            Zone::Cdn(_) => {}
        }
        Ok(w)
    }
    pub async fn plain<Q: tl::RemoteCall>(&mut self, query: &Q, net: &Net) -> Result<Q::Return> {
        let data = query.to_bytes();
        let mut bytes = Vec::with_capacity(20 + data.len());
        bytes.extend_from_slice(&0i64.to_le_bytes());
        bytes.extend_from_slice(&self.plain_clock.next_id().to_le_bytes());
        bytes.extend_from_slice(&(data.len() as i32).to_le_bytes());
        bytes.extend_from_slice(&data);
        self.write(&bytes, net).await?;
        let answer = self.frame(net).await?;
        decode(plain_body(&answer)?)
    }
    /// Never cancel and reuse an unfinished write. Callers must drop this socket on error.
    pub async fn write(&mut self, body: &[u8], net: &Net) -> Result<()> {
        if !body.len().is_multiple_of(4) || body.is_empty() || body.len() > 16 * 1024 * 1024 {
            return Err(Error::BadFrame);
        }
        // Never sleep on an already assembled frame during a server wait.
        // After the first byte the caller completes the frame or closes the stream.
        if !net.ready()? {
            return Err(Error::Paused);
        }
        let mut bytes = DequeBuffer::with_capacity(body.len(), 68);
        bytes.extend_back(body);
        self.codec.pack(&mut bytes);
        timeout(Duration::from_secs(10), self.io.write_all(&bytes[..]))
            .await
            .map_err(|_| Error::Io)?
            .map_err(|_| Error::Io)
    }
    /// read_buf is cancellation safe. The session can service new commands between partial reads.
    pub async fn read(&mut self) -> Result<()> {
        if self.received.len() >= 16 * 1024 * 1024 + 4 {
            return Err(Error::BadFrame);
        }
        self.received.reserve(32 * 1024);
        match self.io.read_buf(&mut self.received).await {
            Ok(0) => Err(Error::Eof),
            Ok(_) => Ok(()),
            Err(_) => Err(Error::Io),
        }
    }
    pub fn pop(&mut self, net: &Net) -> Result<Option<Vec<u8>>> {
        loop {
            let position = match self.codec.unpack(&mut self.received) {
                Ok(p) => p,
                Err(TransportError::MissingBytes) => return Ok(None),
                Err(TransportError::BadStatus { status }) => {
                    return Err(net.observed(Error::transport(status)));
                }
                Err(_) => return Err(Error::BadFrame),
            };
            let payload = self.received[position.data_range].to_vec();
            self.received.drain(..position.next_offset);
            if payload.len() >= 12 {
                return Ok(Some(payload));
            }
            // Abridged validates *both* 4- and 8-byte nonzero transport
            // statuses above. Only zero short NOPs can reach this branch.
        }
    }
    pub async fn frame(&mut self, net: &Net) -> Result<Vec<u8>> {
        loop {
            if let Some(bytes) = self.pop(net)? {
                return Ok(bytes);
            }
            self.read().await?;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Config, policy::tests::guard};
    fn endpoint(last: u8, media: bool, cdn: bool, fixed: bool) -> tl::enums::DcOption {
        tl::enums::DcOption::Option(tl::types::DcOption {
            ipv6: false,
            media_only: media,
            tcpo_only: true,
            cdn,
            r#static: fixed,
            this_port_only: false,
            id: 4,
            ip_address: format!("192.0.2.{last}"),
            port: 443,
            secret: None,
        })
    }
    #[test]
    fn validated_media_precedes_static_and_cdn_is_separate() {
        let n = Net::new(Config::new(1, Some("socks5://127.0.0.1:1".into())), guard()).unwrap();
        let list = [
            endpoint(1, false, false, true),
            endpoint(2, true, false, false),
            endpoint(3, false, true, true),
            endpoint(4, true, false, true),
        ];
        let route = Route::choose(&list, Zone::Media(4), &n).unwrap();
        assert_eq!(route.zone.signed(), -4);
        assert_eq!(
            route.endpoints,
            vec!["192.0.2.4:443".parse::<SocketAddr>().unwrap()]
        );
        assert_eq!(
            Route::choose(&list[..3], Zone::Media(4), &n)
                .unwrap()
                .endpoints[0]
                .ip()
                .to_string(),
            "192.0.2.2"
        );
        assert_eq!(
            Route::choose(&list, Zone::Cdn(4), &n).unwrap().endpoints[0]
                .ip()
                .to_string(),
            "192.0.2.3"
        );
        let mut bad = list[..2].to_vec();
        let tl::enums::DcOption::Option(ref mut o) = bad[1];
        o.secret = Some(vec![0; 16]);
        assert_eq!(
            Route::choose(&bad, Zone::Media(4), &n).unwrap().zone,
            Zone::Regular(4)
        );
        assert!(Route::choose(&bad, Zone::Cdn(4), &n).is_err());
    }
    #[test]
    fn a_regular_family_never_wins_a_media_race() {
        let mut config = Config::new(1, None);
        config.ipv6 = true;
        let net = Net::new(config, guard()).unwrap();
        let mut v6 = endpoint(3, true, false, true);
        let tl::enums::DcOption::Option(ref mut o) = v6;
        o.ipv6 = true;
        o.ip_address = "2001:db8::3".into();
        o.secret = Some(Vec::new());
        let route =
            Route::choose(&[endpoint(1, false, false, true), v6], Zone::Media(4), &net).unwrap();
        assert_eq!(route.zone.signed(), -4);
        assert_eq!(route.endpoints.len(), 1);
        assert!(route.endpoints[0].is_ipv6());
        assert_eq!(Error::transport(444), Error::Route);
    }
    #[test]
    fn plaintext_probe_requires_valid_envelope() {
        let mut b = [0; 24];
        b[8] = 1;
        b[16] = 4;
        assert_eq!(plain_body(&b).unwrap(), [0; 4]);
        for i in [0, 8, 16] {
            b[i] ^= 1;
            assert!(plain_body(&b).is_err());
            b[i] ^= 1;
        }
    }
}
