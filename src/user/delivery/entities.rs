//! Outbound UTF-16 ranges are validated by Send::validate before conversion.
use super::{Account, Entity, canonical, e, t};
use crate::Result;
use grammers_session::{Session, types::PeerId};

impl Account<'_> {
    pub(super) async fn entities(
        &self,
        entities: &[Entity],
    ) -> Result<Option<Vec<e::MessageEntity>>> {
        if entities.is_empty() {
            return Ok(None);
        }
        let mut output = Vec::with_capacity(entities.len());
        for item in entities {
            let offset = item.offset;
            let length = item.length;
            let value = item.value.as_deref().unwrap_or_default();
            let entity = match item.kind.as_str() {
                "mention" => t::MessageEntityMention { offset, length }.into(),
                "hashtag" => t::MessageEntityHashtag { offset, length }.into(),
                "bot_command" => t::MessageEntityBotCommand { offset, length }.into(),
                "url" => t::MessageEntityUrl { offset, length }.into(),
                "email" => t::MessageEntityEmail { offset, length }.into(),
                "bold" => t::MessageEntityBold { offset, length }.into(),
                "italic" => t::MessageEntityItalic { offset, length }.into(),
                "code" => t::MessageEntityCode { offset, length }.into(),
                "phone_number" => t::MessageEntityPhone { offset, length }.into(),
                "cashtag" => t::MessageEntityCashtag { offset, length }.into(),
                "underline" => t::MessageEntityUnderline { offset, length }.into(),
                "strikethrough" => t::MessageEntityStrike { offset, length }.into(),
                "bank_card" => t::MessageEntityBankCard { offset, length }.into(),
                "spoiler" => t::MessageEntitySpoiler { offset, length }.into(),
                "pre" => t::MessageEntityPre {
                    offset,
                    length,
                    language: value.to_owned(),
                }
                .into(),
                "text_link" if !value.is_empty() => t::MessageEntityTextUrl {
                    offset,
                    length,
                    url: value.to_owned(),
                }
                .into(),
                "custom_emoji" => t::MessageEntityCustomEmoji {
                    offset,
                    length,
                    document_id: canonical(value)?,
                }
                .into(),
                "blockquote" | "expandable_blockquote" => t::MessageEntityBlockquote {
                    offset,
                    length,
                    collapsed: item.kind == "expandable_blockquote",
                }
                .into(),
                "text_mention" => {
                    let id = PeerId::user(canonical(value)?).ok_or("invalid_mention")?;
                    let user = if let Some(d) = self.cached(id) {
                        d.reference
                    } else {
                        self.session
                            .peer_ref(id)
                            .await
                            .map_err(|_| "session")?
                            .ok_or("invalid_mention")?
                    };
                    t::InputMessageEntityMentionName {
                        offset,
                        length,
                        user_id: user.into(),
                    }
                    .into()
                }
                _ => return Err("invalid_entity"),
            };
            output.push(entity)
        }
        Ok(Some(output))
    }
}
