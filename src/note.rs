//! Log notes about what clients send: at most one a minute of each kind, with the client's text cut short,
//! so clients can not fill the journal.

use std::{
    collections::HashMap,
    sync::Mutex,
    time::{Duration, Instant},
};

const NOTE_EVERY: Duration = Duration::from_secs(60);
const NOTE_TEXT: usize = 200;

static LAST: Mutex<Option<HashMap<&'static str, Instant>>> = Mutex::new(None);

/// True when a note of this kind may be written now: the first one, then at most one a minute.
pub(crate) fn due(kind: &'static str) -> bool {
    let now = Instant::now();
    let mut last = LAST.lock().unwrap_or_else(|e| e.into_inner());
    let last = last.get_or_insert_with(HashMap::new);
    match last.get(kind) {
        Some(at) if now.duration_since(*at) < NOTE_EVERY => false,
        _ => {
            last.insert(kind, now);
            true
        }
    }
}

/// Client text for a note: at most NOTE_TEXT characters, a longer one ends with its full size.
pub(crate) fn cut(text: &str) -> String {
    match text.char_indices().nth(NOTE_TEXT) {
        Some((at, _)) => format!("{}... ({} bytes)", &text[..at], text.len()),
        None => text.to_owned(),
    }
}
