use std::collections::HashSet;
use std::fmt;
use std::sync::Mutex;

use anyhow::anyhow;
use async_trait::async_trait;
use irc::client::Sender;

use crate::application::ports::{MessageSender, SendOutcome};
use crate::domain::{Channel, Delivery, IrcChannelName, Message};
use crate::errors::{Error, Result};

const MAX_TEXT_BYTES: usize = 350;
const MAX_PREFIX_BYTES: usize = 100;

#[derive(Default)]
struct Connection {
    sender: Option<Sender>,
    joined: HashSet<IrcChannelName>,
}

#[derive(Default)]
pub struct IrcMessageSender {
    connection: Mutex<Connection>,
}

impl IrcMessageSender {
    pub fn connected(&self, sender: Sender) {
        let mut connection = self.connection.lock().unwrap();
        connection.sender = Some(sender);
        connection.joined.clear();
    }

    pub fn disconnected(&self) {
        *self.connection.lock().unwrap() = Connection::default();
    }

    pub fn joined(&self, channel: IrcChannelName) {
        self.connection.lock().unwrap().joined.insert(channel);
    }

    pub fn left(&self, channel: &IrcChannelName) {
        self.connection.lock().unwrap().joined.remove(channel);
    }
}

#[async_trait]
impl MessageSender for IrcMessageSender {
    async fn send(&self, delivery: &Delivery) -> Result<SendOutcome> {
        let Channel::Irc(destination) = delivery.destination() else {
            return Err(Error::Unknown(anyhow!(
                "{} is not an irc channel",
                delivery.destination()
            )));
        };
        let channel = destination.name();
        let connection = self.connection.lock().unwrap();
        let Some(sender) = connection.sender.as_ref() else {
            return Ok(SendOutcome::Unavailable);
        };
        if !connection.joined.contains(channel) {
            return Ok(SendOutcome::Unavailable);
        }

        for line in PrivmsgLines::new(delivery.message())?.lines() {
            match sender.send_privmsg(channel, line) {
                Ok(()) => {}
                Err(irc::error::Error::AsyncChannelClosed) => {
                    return Ok(SendOutcome::Unavailable);
                }
                Err(error) => return Err(Error::Unknown(error.into())),
            }
        }
        Ok(SendOutcome::Sent)
    }
}

pub struct PrivmsgLines {
    lines: Vec<SafeIrcText>,
}

impl PrivmsgLines {
    pub fn new(message: &Message) -> Result<Self> {
        let mut prefix = message.relay_line("").replace(char::is_control, " ");
        if prefix.len() > MAX_PREFIX_BYTES {
            prefix.truncate(prefix.floor_char_boundary(MAX_PREFIX_BYTES - "… ".len()));
            prefix.push_str("… ");
        }

        let mut lines = Vec::new();
        for line in message.body().as_str().split(['\r', '\n']) {
            let line = line.replace(char::is_control, " ");
            if !line.trim().is_empty() {
                for chunk in Self::split_at_byte_limit(&line, MAX_TEXT_BYTES - prefix.len()) {
                    lines.push(SafeIrcText::new(format!("{prefix}{chunk}"))?);
                }
            }
        }
        Ok(Self { lines })
    }

    pub fn lines(&self) -> &[SafeIrcText] {
        &self.lines
    }

    fn split_at_byte_limit(mut text: &str, limit: usize) -> Vec<&str> {
        let mut chunks = Vec::new();
        while text.len() > limit {
            let mut end = text.floor_char_boundary(limit);
            if let Some(space) = text[..end].rfind(' ').filter(|&i| i > 0) {
                end = space;
            }
            chunks.push(&text[..end]);
            text = text[end..].trim_start();
        }
        if !text.is_empty() {
            chunks.push(text);
        }
        chunks
    }
}

pub struct SafeIrcText {
    text: String,
}

impl SafeIrcText {
    pub fn new(text: String) -> Result<Self> {
        if text.trim().is_empty() {
            return Err(Error::Unknown(anyhow!("irc text is blank")));
        }
        if text.contains(char::is_control) {
            return Err(Error::Unknown(anyhow!(
                "irc text contains control characters: {text:?}"
            )));
        }
        if text.len() > MAX_TEXT_BYTES {
            return Err(Error::Unknown(anyhow!(
                "irc text is longer than {MAX_TEXT_BYTES} bytes: {text:?}"
            )));
        }
        Ok(Self { text })
    }
}

impl fmt::Display for SafeIrcText {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.text)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::{MatrixRoom, MessageBody, MessageKind};

    mod privmsg_lines {
        use super::*;

        #[test]
        fn keeps_lines_valid_with_long_names_and_multiline_messages() {
            let sender = format!("Alice\r\n{}", "é".repeat(200));
            let body = format!("first\rsecond\0line\n{}", "🦀".repeat(180));

            let lines = lines(&message(MessageKind::Normal, &sender, &body));

            let prefix = format!("<Alice  {}… ", "é".repeat(44));
            assert_eq!(
                lines,
                vec![
                    format!("{prefix}first"),
                    format!("{prefix}second line"),
                    format!("{prefix}{}", "🦀".repeat(62)),
                    format!("{prefix}{}", "🦀".repeat(62)),
                    format!("{prefix}{}", "🦀".repeat(56)),
                ]
            );
        }

        #[test]
        fn relays_every_non_blank_line_with_the_sender_prefix() {
            let cases = [
                (MessageKind::Normal, "hello", vec!["<alice> hello"]),
                (MessageKind::Action, "waves", vec!["* alice waves"]),
                (
                    MessageKind::Normal,
                    "one\ntwo",
                    vec!["<alice> one", "<alice> two"],
                ),
                (
                    MessageKind::Normal,
                    "one\r\ntwo",
                    vec!["<alice> one", "<alice> two"],
                ),
                (
                    MessageKind::Normal,
                    "one\rtwo",
                    vec!["<alice> one", "<alice> two"],
                ),
                (
                    MessageKind::Normal,
                    "one\n\n \t \r\ntwo\n",
                    vec!["<alice> one", "<alice> two"],
                ),
                (MessageKind::Action, "a\nb", vec!["* alice a", "* alice b"]),
                (
                    MessageKind::Normal,
                    "  indented",
                    vec!["<alice>   indented"],
                ),
            ];
            for (kind, body, expected) in cases {
                let lines = lines(&message(kind, "alice", body));
                assert_eq!(lines, expected, "{body:?}");
            }
        }

        #[test]
        fn replaces_control_characters_in_bodies_and_sender_names() {
            let cases = [
                ("alice", "a\0b", vec!["<alice> a b"]),
                ("alice", "a\tb", vec!["<alice> a b"]),
                (
                    "alice",
                    "\u{1}ACTION waves\u{1}",
                    vec!["<alice>  ACTION waves "],
                ),
                (
                    "alice",
                    "\u{2}bold\u{2} \u{3}04red",
                    vec!["<alice>  bold   04red"],
                ),
                ("alice", "del\u{7f}", vec!["<alice> del "]),
                ("alice", "next\u{85}line", vec!["<alice> next line"]),
                ("alice", "\0\u{1}", vec![]),
                ("al\r\nice", "hi", vec!["<al  ice> hi"]),
                ("al\nice", "hi", vec!["<al ice> hi"]),
                ("\0alice\u{1}", "hi", vec!["< alice > hi"]),
            ];
            for (sender, body, expected) in cases {
                let lines = lines(&message(MessageKind::Normal, sender, body));
                assert_eq!(lines, expected, "{sender:?} {body:?}");
            }
        }

        #[test]
        fn sanitizes_every_control_character() {
            for control in ('\0'..='\u{9f}').filter(|character| character.is_control()) {
                let lines = lines(&message(
                    MessageKind::Normal,
                    &format!("a{control}b"),
                    &format!("x{control}y"),
                ));
                let expected = if matches!(control, '\r' | '\n') {
                    vec!["<a b> x", "<a b> y"]
                } else {
                    vec!["<a b> x y"]
                };
                assert_eq!(lines, expected, "{control:?}");
            }
        }

        #[test]
        fn splits_long_lines_exactly_at_the_text_limit() {
            let fits = "a".repeat(MAX_TEXT_BYTES - "<alice> ".len());
            let too_long = format!("{fits}a");

            assert_eq!(
                lines(&message(MessageKind::Normal, "alice", &fits)),
                vec![format!("<alice> {fits}")]
            );
            assert_eq!(
                lines(&message(MessageKind::Normal, "alice", &too_long)),
                vec![format!("<alice> {fits}"), "<alice> a".to_owned()]
            );
        }

        #[test]
        fn splits_long_lines_between_words() {
            let words = |range: std::ops::Range<usize>| {
                range
                    .map(|i| format!("word{i}"))
                    .collect::<Vec<_>>()
                    .join(" ")
            };

            let lines = lines(&message(MessageKind::Normal, "alice", &words(0..200)));

            assert_eq!(
                lines,
                vec![
                    format!("<alice> {}", words(0..50)),
                    format!("<alice> {}", words(50..98)),
                    format!("<alice> {}", words(98..141)),
                    format!("<alice> {}", words(141..183)),
                    format!("<alice> {}", words(183..200)),
                ]
            );
        }

        #[test]
        fn splits_multibyte_text_on_character_boundaries() {
            let cases = [
                (
                    "é".repeat(400),
                    vec!["é".repeat(171), "é".repeat(171), "é".repeat(58)],
                ),
                (
                    "🦀".repeat(200),
                    vec!["🦀".repeat(85), "🦀".repeat(85), "🦀".repeat(30)],
                ),
                ("🦀é".repeat(100), vec!["🦀é".repeat(57), "🦀é".repeat(43)]),
            ];
            for (text, chunks) in cases {
                let lines = lines(&message(MessageKind::Normal, "dave", &text));
                assert_eq!(
                    lines,
                    chunks
                        .iter()
                        .map(|chunk| format!("<dave> {chunk}"))
                        .collect::<Vec<_>>()
                );
            }
        }

        #[test]
        fn truncates_long_sender_names_on_character_boundaries() {
            let cases = [
                ("a".repeat(97), format!("<{}> ", "a".repeat(97))),
                ("a".repeat(98), format!("<{}… ", "a".repeat(95))),
                ("a".repeat(500), format!("<{}… ", "a".repeat(95))),
                ("é".repeat(100), format!("<{}… ", "é".repeat(47))),
                ("🦀".repeat(50), format!("<{}… ", "🦀".repeat(23))),
            ];
            for (sender, prefix) in cases {
                let lines = lines(&message(MessageKind::Normal, &sender, "hi"));
                assert_eq!(lines, vec![format!("{prefix}hi")], "{sender}");
            }
        }

        fn message(kind: MessageKind, sender: &str, body: &str) -> Message {
            Message::new(
                Channel::Matrix(MatrixRoom::new("!room:example.org").unwrap()),
                None,
                sender.to_owned(),
                kind,
                MessageBody::new(body).unwrap(),
            )
        }

        fn lines(message: &Message) -> Vec<String> {
            PrivmsgLines::new(message)
                .unwrap()
                .lines()
                .iter()
                .map(ToString::to_string)
                .collect()
        }
    }

    mod safe_irc_text {
        use super::*;

        #[test]
        fn accepts_text_up_to_the_limit() {
            for text in [
                "<alice> hi".to_owned(),
                "a".repeat(MAX_TEXT_BYTES),
                "é".repeat(MAX_TEXT_BYTES / 2),
            ] {
                assert_eq!(SafeIrcText::new(text.clone()).unwrap().to_string(), text);
            }
        }

        #[test]
        fn rejects_blank_text() {
            for text in ["", " ", "   "] {
                assert!(SafeIrcText::new(text.to_owned()).is_err(), "{text:?}");
            }
        }

        #[test]
        fn rejects_every_control_character() {
            for control in ('\0'..='\u{9f}').filter(|character| character.is_control()) {
                assert!(
                    SafeIrcText::new(format!("a{control}b")).is_err(),
                    "{control:?}"
                );
            }
        }

        #[test]
        fn rejects_text_over_the_limit() {
            for text in [
                "a".repeat(MAX_TEXT_BYTES + 1),
                format!("{}a", "é".repeat(MAX_TEXT_BYTES / 2)),
            ] {
                assert!(SafeIrcText::new(text).is_err());
            }
        }
    }
}
