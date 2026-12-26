use super::*;

impl Ledger {
    fn targets(&self, id: i64) -> Vec<i64> {
        self.control
            .groups
            .get(&id)
            .map_or_else(|| vec![id], |g| g.ids.clone())
    }
    fn knows(&self, id: i64) -> bool {
        self.control.recent.contains_key(&id)
            || self.work.iter().any(|p| p.marked(id))
            || self.control.ping.is_some_and(|(s, _)| s.id == id)
            || self.control.states.contains_key(&id)
            || self.control.groups.contains_key(&id)
    }
    fn related(&self, e: &Event) -> bool {
        match e {
            Event::Rpc(id, _) => self.knows(*id),
            Event::Pong(id, ping) => self
                .control
                .ping
                .is_some_and(|(s, p)| s.id == *id && p == *ping),
            Event::Bad { target, seq, .. } => {
                let expected = self
                    .work
                    .iter()
                    .filter_map(|p| p.stamp)
                    .find(|s| s.id == *target)
                    .map(|s| s.seq)
                    .or_else(|| self.control.groups.get(target).map(|g| g.seq))
                    .or_else(|| self.control.recent.get(target).copied())
                    .or_else(|| {
                        self.control
                            .ping
                            .filter(|(s, _)| s.id == *target)
                            .map(|(s, _)| s.seq)
                    });
                expected == Some(*seq)
            }
            Event::New(id, _) | Event::Detail(Some(id), _) => self.knows(*id),
            Event::Ack(ids) => ids.iter().any(|&id| self.knows(id)),
            Event::All(ids, states) => {
                ids.len() == states.len() && ids.iter().any(|&id| self.knows(id))
            }
            Event::State(id, states) => self
                .control
                .states
                .get(id)
                .is_some_and(|q| q.ids.len() == states.len()),
            _ => false,
        }
    }
    fn states(&mut self, ids: &[i64], states: &[u8]) -> Result<()> {
        if ids.len() != states.len() {
            return Err(Error::Protocol);
        }
        for (&id, &state) in ids.iter().zip(states) {
            if let Some(p) = self.work.iter_mut().find(|p| p.marked(id)) {
                if state & 7 == 4 {
                    p.ack = true;
                } else {
                    p.replay();
                }
            }
        }
        Ok(())
    }
    fn bad(
        &mut self,
        net: &Net,
        target: i64,
        code: i32,
        salt: Option<i64>,
        outer: i64,
    ) -> Result<()> {
        let ids = self.targets(target);
        if self.control.groups.contains_key(&target) {
            // The envelope is replaced on replay even if inner RPCs keep their IDs.
            self.control.retire(target);
        }
        if !self
            .work
            .iter()
            .any(|p| p.stamp.is_some_and(|s| ids.contains(&s.id)))
        {
            self.control.corrections += 1;
            if self.control.corrections > MAX_CORRECTIONS {
                return Err(Error::RetryBudget);
            }
        }
        if matches!(code, 16 | 17) {
            self.session
                .correct(outer, code == 17)
                .map_err(|_| Error::Protocol)?;
        }
        if code == 48 {
            self.session.salt = salt.ok_or(Error::Protocol)?;
        }
        if !matches!(code, 16 | 17 | 32 | 33 | 48 | 64) {
            for &id in &ids {
                self.control.retire(id);
            }
            let mut retained = VecDeque::new();
            for p in self.work.drain(..) {
                if p.stamp.is_some_and(|s| ids.contains(&s.id)) {
                    let _ = p.call.reply.send(Err(Error::Protocol));
                } else {
                    retained.push_back(p)
                }
            }
            self.work = retained;
            return Ok(());
        }
        net.stats.protocol_fixes.fetch_add(1, Relaxed);
        if matches!(code, 32 | 33) {
            return self.reset(net);
        }
        let rollback = (code == 17).then(|| self.session.next_id());
        for id in &ids {
            if let Some(q) = self.control.states.remove(id) {
                if q.answers {
                    self.control.ask.extend(q.ids);
                } else {
                    for p in &mut self.work {
                        if !p.due && p.stamp.is_some_and(|s| q.ids.contains(&s.id)) {
                            p.state_at = Some(Instant::now());
                            self.control.immediate_check = true;
                        }
                    }
                }
            }
            if self.control.ping.is_some_and(|(s, _)| s.id == *id) {
                self.control.send_ping = true;
            }
            if !self.work.iter().any(|p| p.marked(*id)) {
                self.control.retire(*id);
            }
        }
        for p in &mut self.work {
            let Some(s) = p.stamp else { continue };
            if !ids.contains(&s.id) && rollback.is_none_or(|now| s.id <= now) {
                continue;
            }
            p.fixes += 1;
            if p.fixes > MAX_CORRECTIONS {
                return Err(Error::RetryBudget);
            }
            if code == 17 || (code == 16 && p.fixes > 1) {
                // Immediately disconnect the old reply mapping.
                self.control.retire(s.id);
                p.stamp = None;
                p.reissue();
            } else {
                p.replay();
            }
        }
        Ok(())
    }
    pub fn receive(&mut self, frame: &mut [u8], temp: &Temp, net: &Net) -> Result<usize> {
        let message = self
            .session
            .open(&temp.key, frame)
            .map_err(|_| Error::BadFrame)?;
        let events = packet::parse(&message)?;
        self.apply(message.stamp, message.salt, events, net)
    }
    pub(super) fn apply(
        &mut self,
        outer: Stamp,
        salt: i64,
        events: Vec<packet::Inbound>,
        net: &Net,
    ) -> Result<usize> {
        let session_id = self.session.id();
        let mut completed = 0;
        let mut terminal = None;
        let outer_bad = !self.session.accepts_time(outer.id);
        if outer_bad && !events.iter().any(|e| self.related(&e.event)) {
            return Ok(0);
        }
        match self.control.receive(outer) {
            Err(_) => {
                self.reset(net)?;
                return Ok(0);
            }
            Ok(false) => return Ok(0),
            Ok(true) => (),
        }
        if outer_bad {
            let rollback = (outer.id >> 32)
                < grammers_mtproto::envelope::seconds() + i64::from(self.session.offset());
            self.session
                .correct(outer.id, rollback)
                .map_err(|_| Error::Protocol)?;
        }
        for packet::Inbound { stamp, event } in events {
            if self.session.id() != session_id {
                break;
            }
            let matched = self.related(&event);
            if stamp.id != outer.id {
                if !self.session.accepts_time(stamp.id) && !matched {
                    continue;
                }
                match self.control.receive(stamp) {
                    Err(_) => {
                        self.reset(net)?;
                        break;
                    }
                    Ok(false) => continue,
                    Ok(true) => (),
                }
            }
            if matched && salt != 0 && (outer_bad || self.session.salt == 0) {
                self.session.salt = salt;
            }
            match event {
                Event::Rpc(id, result) => {
                    if !matched {
                        continue;
                    }
                    if let Err(e @ (Error::KeyExpired | Error::Limit(_) | Error::AuthorizationLost)) =
                        result
                        && (terminal.is_none()
                            || matches!(e, Error::Limit(_) | Error::AuthorizationLost))
                    {
                        terminal = Some(e);
                    }
                    // Server waits and account loss apply even to cancelled RPCs.
                    if let Err(e @ (Error::Wait(_) | Error::Limit(_) | Error::AuthorizationLost)) =
                        result
                    {
                        net.observed(e);
                    }
                    let Some(i) = self.work.iter().position(|p| p.marked(id)) else {
                        continue;
                    };
                    let p = self.work.remove(i).unwrap();
                    let answer = match result {
                        Err(e @ (Error::Wait(_) | Error::Limit(_) | Error::AuthorizationLost)) => {
                            Err(e)
                        }
                        Err(e) => Err(net.observed(e)),
                        Ok(body) => p.call.query.parse(&body),
                    };
                    if answer.is_ok() {
                        self.initialized = true;
                        self.resets = 0;
                        self.control.corrections = 0;
                    }
                    let _ = p.call.reply.send(answer);
                    completed += 1;
                }
                Event::Ack(ids) => {
                    for id in ids {
                        let targets = self.targets(id);
                        if self.control.groups.remove(&id).is_some() {
                            self.control.recent.remove(&id);
                        }
                        for target in targets {
                            if let Some(p) = self.work.iter_mut().find(|p| p.marked(target)) {
                                p.ack = true;
                            }
                        }
                    }
                }
                Event::Pong(id, _) if matched => {
                    self.control.corrections = 0;
                    if salt != 0 {
                        self.session.salt = salt;
                    }
                    self.control.retire(id);
                }
                Event::Bad {
                    target, code, salt, ..
                } if matched => self.bad(net, target, code, salt, outer.id)?,
                Event::State(id, state) => {
                    if let Some(q) = self.control.states.remove(&id) {
                        self.control.retire(id);
                        self.states(&q.ids, &state)?;
                    }
                }
                Event::All(ids, state) => self.states(&ids, &state)?,
                Event::Detail(req, answer)
                    if (req.is_none() || matched) && answer > 0 && answer & 1 == 1 =>
                {
                    if let Some(id) = req
                        && let Some(p) = self.work.iter_mut().find(|p| p.marked(id))
                    {
                        p.ack = true;
                    }
                    if self.control.seen.contains(&answer) || answer <= self.control.floor {
                        self.control.ack(answer);
                    } else {
                        self.control.ask.insert(answer);
                    }
                }
                Event::New(first, salt) if matched => {
                    self.session.salt = salt;
                    for p in &mut self.work {
                        if p.stamp.is_some_and(|s| s.id < first) {
                            p.replay();
                        }
                    }
                }
                _ => (),
            }
        }
        while self.control.seen.len() > HISTORY {
            self.control.floor = self.control.seen.pop_first().unwrap();
        }
        if let Some(e) = terminal {
            return Err(e);
        }
        Ok(completed)
    }
}
