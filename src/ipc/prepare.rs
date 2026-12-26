//! Short-lived routing hints from verified single-message lookups.
use super::{Service, download::Item};
use serde::Deserialize;
use std::{cell::RefCell, collections::VecDeque, time::Duration};
use tdl_rust::user::Media;
use tokio::time::Instant;

#[derive(Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
pub(super) struct Target {
    peer: String,
    message_id: i32,
    media_id: String,
    size: u64,
}

impl From<&Item> for Target {
    fn from(item: &Item) -> Self {
        Self {
            peer: item.peer.clone(),
            message_id: item.message_id,
            media_id: item.media_id.clone(),
            size: item.size,
        }
    }
}

// Keep neither file references nor authorization material. A new answer for
// the same message invalidates the old hint even if the media disappeared.
#[derive(Default)]
pub(super) struct Hints(RefCell<VecDeque<(Target, i32, Instant)>>);

impl Hints {
    pub fn observe(&self, peer: &str, message_id: i32, media: Option<&Media>) {
        let mut entries = self.0.borrow_mut();
        entries.retain(|(t, _, _)| t.peer != peer || t.message_id != message_id);
        let Some(m) = media.filter(|m| m.size >= desktop_download::LARGE_FILE && m.dc > 0) else {
            return;
        };
        let target = Target {
            peer: peer.to_owned(),
            message_id,
            media_id: m.id.clone(),
            size: m.size,
        };
        entries.push_front((target, m.dc, Instant::now() + Duration::from_secs(60)));
        entries.truncate(32);
    }

    fn take(&self, target: &Target) -> Option<i32> {
        let mut entries = self.0.borrow_mut();
        let i = entries.iter().position(|(t, _, _)| t == target)?;
        let (_, dc, until) = entries.remove(i)?;
        (Instant::now() < until).then_some(dc)
    }
}

impl Service<'_> {
    pub(super) fn prepare_download(&self, target: &Target) -> bool {
        self.hints
            .take(target)
            .is_some_and(|dc| self.backend.prepare(self.user.pool, dc))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use tokio::time::advance;

    #[test]
    fn preparation_accepts_only_the_message_identity() {
        use super::super::Command;
        let request = json!({"op":"prepare_download","args":{
            "peer":"-42","message_id":7,"media_id":"document:91","size":16 << 20
        }});
        assert!(matches!(
            serde_json::from_value(request.clone()),
            Ok(Command::PrepareDownload(_))
        ));
        for (field, value) in [("dc", json!(4)), ("path", json!("file.bin"))] {
            let mut forged = request.clone();
            forged["args"][field] = value;
            assert!(serde_json::from_value::<Command>(forged).is_err());
        }
    }

    #[tokio::test(start_paused = true)]
    async fn hints_match_the_whole_identity_once_and_expire() {
        let hints = Hints::default();
        let mut target = Target {
            peer: "-42".into(),
            message_id: 7,
            media_id: "document:91".into(),
            size: 16 << 20,
        };
        let mut media = Media {
            kind: "document",
            id: target.media_id.clone(),
            size: target.size,
            dc: 4,
            date: 1,
            name: None,
            mime: String::new(),
            width: None,
            height: None,
            duration: None,
            title: None,
            performer: None,
        };
        assert!(json!(&media).get("dc").is_none());
        hints.observe("-42", 7, Some(&media));
        target.size += 1;
        assert_eq!(hints.take(&target), None);
        target.size -= 1;
        target.peer = "-43".into();
        assert_eq!(hints.take(&target), None);
        target.peer = "-42".into();
        target.message_id += 1;
        assert_eq!(hints.take(&target), None);
        target.message_id -= 1;
        target.media_id = "document:92".into();
        assert_eq!(hints.take(&target), None);
        target.media_id = media.id.clone();
        assert_eq!(hints.take(&target), Some(4));
        assert_eq!(hints.take(&target), None);
        hints.observe("-42", 7, Some(&media));
        advance(Duration::from_secs(61)).await;
        assert_eq!(hints.take(&target), None);
        hints.observe("-42", 7, Some(&media));
        hints.observe("-42", 7, None);
        assert_eq!(hints.take(&target), None);
        media.size -= 1;
        target.size = media.size;
        hints.observe("-42", 7, Some(&media));
        assert_eq!(hints.take(&target), None);
    }
}
