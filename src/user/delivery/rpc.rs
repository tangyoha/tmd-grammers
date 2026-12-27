use super::{Account, Dialog, Item, Publication, Send, Sent, e, t};
use crate::{Result, connections::ControlError};
use grammers_client::{
    InvocationError,
    tl::{RemoteCall, functions::messages as rpc},
};
use grammers_session::types::PeerId;
use std::collections::{HashMap, HashSet};

/// A timeout after dispatch and a duplicate random id are both ambiguous.
/// Even the caller cannot know whether Telegram accepted the first request.
fn delivery_error(error: ControlError) -> &'static str {
    match error {
        ControlError::Rpc(InvocationError::Rpc(r))
            if r.is("RANDOM_ID_DUPLICATE") || r.is("TIMEOUT") || r.is("RPC_CALL_FAIL") =>
        {
            "send_unknown"
        }
        ControlError::Rpc(InvocationError::Rpc(r)) if r.code == 401 => "unauthorized",
        ControlError::Rpc(InvocationError::Rpc(r)) if matches!(r.code, 420 | 429) => "flood_wait",
        ControlError::Rpc(InvocationError::Rpc(r)) if r.is("MEDIA_CAPTION_TOO_LONG") => {
            "caption_too_long"
        }
        ControlError::Rpc(InvocationError::Rpc(r)) if r.is("MESSAGE_TOO_LONG") => "text_too_long",
        ControlError::Rpc(InvocationError::Rpc(r))
            if [
                "CHAT_WRITE_FORBIDDEN",
                "CHAT_FORWARDS_RESTRICTED",
                "CHAT_ADMIN_REQUIRED",
                "CHANNEL_PRIVATE",
                "TOPIC_CLOSED",
                "TOPIC_DELETED",
                "MEDIA_INVALID",
                "MESSAGE_EMPTY",
                "ENTITY_BOUNDS_INVALID",
                "CHAT_SEND_MEDIA_FORBIDDEN",
                "USER_BANNED_IN_CHANNEL",
                "CHAT_SEND_PHOTOS_FORBIDDEN",
                "CHAT_SEND_VIDEOS_FORBIDDEN",
                "CHAT_SEND_DOCS_FORBIDDEN",
                "CHAT_SEND_PLAIN_FORBIDDEN",
                "CHAT_SEND_AUDIOS_FORBIDDEN",
                "CHAT_SEND_VOICES_FORBIDDEN",
            ]
            .iter()
            .any(|name| r.is(name)) =>
        {
            "send_rejected"
        }
        _ => "send_unknown",
    }
}

fn receipts(peer: PeerId, randoms: &[i64], result: e::Updates) -> Sent {
    let updates = match result {
        e::Updates::Updates(x) => x.updates,
        e::Updates::Combined(x) => x.updates,
        e::Updates::UpdateShort(x) => vec![x.update],
        e::Updates::UpdateShortSentMessage(x) if randoms.len() == 1 && x.id > 0 => {
            return Sent {
                ids: vec![Some(x.id)],
            };
        }
        _ => {
            return Sent {
                ids: vec![None; randoms.len()],
            };
        }
    };
    let mut matched = HashMap::new();
    let mut invalid = HashSet::new();
    let mut observed = HashSet::new();
    let mut destination_ids = HashSet::new();
    for update in updates {
        let msg = match update {
            e::Update::MessageId(x) => {
                if x.id <= 0 || !randoms.contains(&x.random_id) {
                    continue;
                }
                if let Some(old) = matched.insert(x.random_id, x.id)
                    && old != x.id
                {
                    invalid.insert(x.id);
                    invalid.insert(old);
                }
                continue;
            }
            e::Update::NewMessage(x) => x.message,
            e::Update::NewChannelMessage(x) => x.message,
            _ => continue,
        };
        if let e::Message::Message(m) = msg {
            observed.insert(m.id);
            if PeerId::from(m.peer_id) == peer {
                destination_ids.insert(m.id);
            }
        }
    }
    let ids = randoms
        .iter()
        .map(|r| {
            matched.get(r).copied().filter(|id| {
                !invalid.contains(id)
                    && (!observed.contains(id) || destination_ids.contains(id))
                    && matched.values().filter(|x| *x == id).count() == 1
            })
        })
        .collect();
    Sent { ids }
}

impl Account<'_> {
    async fn deliver<R: RemoteCall<Return = e::Updates>>(
        &self,
        req: &R,
        dest: &Dialog,
        randoms: &[i64],
        publication: &Publication<'_>,
    ) -> Result<Sent> {
        let updates = self
            .pool
            .publish_rpc(|| {
                publication.arm()?;
                Ok(self.client.invoke(req))
            })
            .await
            .map_err(|e| match e {
                ControlError::Stopped(code) if !publication.started() => code,
                _ => delivery_error(e),
            })?;
        Ok(receipts(dest.reference.id, randoms, updates))
    }

    pub(super) async fn forward(
        &self,
        job: &Send,
        source: &Dialog,
        dest: &Dialog,
        ids: Vec<i32>,
        randoms: Vec<i64>,
        publication: &Publication<'_>,
    ) -> Result<Sent> {
        let request = rpc::ForwardMessages {
            silent: false,
            background: false,
            with_my_score: false,
            drop_author: false,
            drop_media_captions: false,
            noforwards: false,
            allow_paid_floodskip: false,
            from_ephemeral: false,
            from_peer: source.reference.into(),
            id: ids,
            random_id: randoms.clone(),
            to_peer: dest.reference.into(),
            top_msg_id: job.topic,
            reply_to: job.reply.and_then(|_| job.reply_to()),
            schedule_date: None,
            schedule_repeat_period: None,
            send_as: None,
            quick_reply_shortcut: None,
            effect: None,
            video_timestamp: None,
            allow_paid_stars: None,
            suggested_post: None,
        };
        self.deliver(&request, dest, &randoms, publication).await
    }

    pub(super) async fn publish(
        &self,
        job: &Send,
        dest: &Dialog,
        mut items: Vec<Item>,
        randoms: Vec<i64>,
        publication: &Publication<'_>,
    ) -> Result<Sent> {
        let peer = dest.reference.into();
        let reply_to = job.reply_to();
        if items.len() > 1 {
            let mut multi_media = Vec::new();
            for item in items {
                multi_media.push(
                    t::InputSingleMedia {
                        media: item.media.ok_or("invalid_album")?,
                        message: item.text,
                        entities: item.entities,
                        random_id: item.random_id,
                    }
                    .into(),
                );
            }
            let request = rpc::SendMultiMedia {
                peer,
                reply_to,
                multi_media,
                silent: false,
                background: false,
                clear_draft: false,
                noforwards: false,
                update_stickersets_order: false,
                invert_media: false,
                allow_paid_floodskip: false,
                schedule_date: None,
                send_as: None,
                quick_reply_shortcut: None,
                effect: None,
                allow_paid_stars: None,
            };
            return self.deliver(&request, dest, &randoms, publication).await;
        }
        let Item {
            media,
            text: message,
            entities,
            random_id,
        } = items.pop().ok_or("invalid_delivery")?;
        if let Some(media) = media {
            let request = rpc::SendMedia {
                peer,
                reply_to,
                media,
                message,
                entities,
                random_id,
                silent: false,
                background: false,
                clear_draft: false,
                noforwards: false,
                update_stickersets_order: false,
                invert_media: false,
                allow_paid_floodskip: false,
                reply_markup: None,
                schedule_date: None,
                schedule_repeat_period: None,
                send_as: None,
                quick_reply_shortcut: None,
                effect: None,
                allow_paid_stars: None,
                suggested_post: None,
            };
            self.deliver(&request, dest, &randoms, publication).await
        } else {
            let request = rpc::SendMessage {
                peer,
                reply_to,
                message,
                entities,
                random_id,
                no_webpage: false,
                silent: false,
                background: false,
                clear_draft: false,
                noforwards: false,
                update_stickersets_order: false,
                invert_media: false,
                allow_paid_floodskip: false,
                reply_markup: None,
                schedule_date: None,
                schedule_repeat_period: None,
                send_as: None,
                quick_reply_shortcut: None,
                effect: None,
                allow_paid_stars: None,
                suggested_post: None,
                rich_message: None,
            };
            self.deliver(&request, dest, &randoms, publication).await
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn mapped(keys: &[(i64, i32)]) -> Sent {
        let updates = keys
            .iter()
            .map(|&(random_id, id)| t::UpdateMessageId { random_id, id }.into())
            .collect();
        receipts(
            PeerId::user(7).unwrap(),
            &[31, 32],
            t::Updates {
                updates,
                users: vec![],
                chats: vec![],
                date: 1,
                seq: 1,
            }
            .into(),
        )
    }
    #[test]
    fn album_receipts_are_correlated_by_random_id_and_preserve_unknowns() {
        assert_eq!(mapped(&[(32, 88), (31, 69)]).ids, vec![Some(69), Some(88)]);
        assert_eq!(mapped(&[(32, 88), (91, 69)]).ids, vec![None, Some(88)]);
        assert_eq!(mapped(&[(32, 88), (31, 88)]).ids, vec![None, None]);
        assert_eq!(mapped(&[(32, 88), (32, 89)]).ids, vec![None, None]);
    }
    #[test]
    fn write_classification_is_conservative() {
        let error = |code, name: &str| {
            ControlError::Rpc(InvocationError::Rpc(grammers_client::sender::RpcError {
                code,
                name: name.into(),
                value: None,
                caused_by: None,
            }))
        };
        assert_eq!(
            delivery_error(error(400, "RANDOM_ID_DUPLICATE")),
            "send_unknown"
        );
        assert_eq!(
            delivery_error(error(403, "CHAT_WRITE_FORBIDDEN")),
            "send_rejected"
        );
        assert_eq!(delivery_error(error(500, "SENSITIVE")), "send_unknown");
        assert_eq!(
            delivery_error(error(400, "MEDIA_CAPTION_TOO_LONG")),
            "caption_too_long"
        );
        assert_eq!(
            delivery_error(error(400, "MESSAGE_TOO_LONG")),
            "text_too_long"
        );
        assert_eq!(delivery_error(error(420, "FLOOD_WAIT")), "flood_wait");
    }
}
