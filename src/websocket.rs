//! Electrum over WebSocket (RFC 6455) for web wallets, behind a proxy that does the TLS (Caddy, IIS): each message of
//! a client is one Electrum request, each answer and notification goes back as one text message. No extension
//! (compression) and no subprotocol is agreed.

use std::{
    io::{self, BufReader, Cursor, ErrorKind, Read},
    net::TcpStream,
    sync::atomic::{AtomicUsize, Ordering},
    time::{Duration, Instant},
};

use anyhow::{Context, Result};
use crossbeam_channel::Sender;

use crate::bitcoin::hashes::{sha1, Hash};

/// WebSocket clients connected at the same time, more are refused with 503 (each takes two threads)
pub(crate) const MAX_CLIENTS: usize = 100;

/// The opening request (request line and headers) at most this long, a longer one is refused
const MAX_OPENING: usize = 8192;

/// The whole opening request must arrive within this time
const OPENING_TIMEOUT: Duration = Duration::from_secs(10);

/// Our HTTP answers to a refused opening request must be sent within this time
const REFUSE_TIMEOUT: Duration = Duration::from_secs(1);

/// A client that sends nothing for this long is closed (wallets ping long before that)
const IDLE: Duration = Duration::from_secs(600);

/// Close codes (RFC 6455 7.4.1)
const CLOSE_NORMAL: u16 = 1000;
const CLOSE_PROTOCOL: u16 = 1002;
const CLOSE_NOT_UTF8: u16 = 1007;
const CLOSE_TOO_BIG: u16 = 1009;

/// A close frame holds at most 125 bytes: the code and at most this much text
const CLOSE_TEXT: usize = 123;

/// Opcodes
const OP_CONTINUE: u8 = 0x0;
pub(crate) const OP_TEXT: u8 = 0x1;
const OP_BINARY: u8 = 0x2;
const OP_CLOSE: u8 = 0x8;
const OP_PING: u8 = 0x9;
const OP_PONG: u8 = 0xA;

/// Added to the client's key for the answer key (RFC 6455 1.3)
const GUID: &str = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";

static CLIENTS: AtomicUsize = AtomicUsize::new(0);

/// One of the MAX_CLIENTS places, given back when the connection's reading thread ends
pub(crate) struct Slot;

impl Slot {
    pub(crate) fn take() -> Option<Slot> {
        if CLIENTS.fetch_add(1, Ordering::AcqRel) < MAX_CLIENTS {
            Some(Slot)
        } else {
            CLIENTS.fetch_sub(1, Ordering::AcqRel);
            None
        }
    }
}

impl Drop for Slot {
    fn drop(&mut self) {
        CLIENTS.fetch_sub(1, Ordering::AcqRel);
    }
}

/// What the reading thread has the connection's writer send between the answers
pub(crate) enum Control {
    Pong(Vec<u8>),
    Close(u16, String),
}

/// Header of an unmasked frame that ends its message
pub(crate) fn frame_head(opcode: u8, len: usize) -> Vec<u8> {
    let mut head = vec![0x80 | opcode];
    if len < 126 {
        head.push(len as u8);
    } else if len <= 0xFFFF {
        head.push(126);
        head.extend_from_slice(&(len as u16).to_be_bytes());
    } else {
        head.push(127);
        head.extend_from_slice(&(len as u64).to_be_bytes());
    }
    head
}

/// Whole frame of a pong or close
pub(crate) fn control_frame(control: Control) -> Vec<u8> {
    let (opcode, payload) = match control {
        Control::Pong(payload) => (OP_PONG, payload),
        Control::Close(code, text) => {
            let mut end = text.len().min(CLOSE_TEXT);
            while !text.is_char_boundary(end) {
                end -= 1;
            }
            let mut payload = code.to_be_bytes().to_vec();
            payload.extend_from_slice(&text.as_bytes()[..end]);
            (OP_CLOSE, payload)
        }
    };
    let mut frame = frame_head(opcode, payload.len());
    frame.extend_from_slice(&payload);
    frame
}

fn base64(data: &[u8]) -> String {
    const SIGNS: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(data.len().div_ceil(3) * 4);
    for chunk in data.chunks(3) {
        let n = (u32::from(chunk[0]) << 16)
            | (u32::from(chunk.get(1).copied().unwrap_or(0)) << 8)
            | u32::from(chunk.get(2).copied().unwrap_or(0));
        for i in 0..4u32 {
            if i as usize <= chunk.len() {
                out.push(SIGNS[((n >> (18 - 6 * i)) & 63) as usize] as char);
            } else {
                out.push('=');
            }
        }
    }
    out
}

fn accept_key(key: &str) -> String {
    let mut data = key.as_bytes().to_vec();
    data.extend_from_slice(GUID.as_bytes());
    base64(&sha1::Hash::hash(&data).to_byte_array())
}

/// The client's key: 16 bytes in base64
fn valid_key(key: &str) -> bool {
    key.len() == 24
        && key.ends_with("==")
        && key[..22].bytes().all(|b| b.is_ascii_alphanumeric() || b == b'+' || b == b'/')
}

/// True when the comma separated header value holds this word
fn has_token(value: &str, token: &str) -> bool {
    value.split(',').any(|word| word.trim().eq_ignore_ascii_case(token))
}

fn is_timeout(e: &io::Error) -> bool {
    matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut)
}

/// Writes all of `buf` before `deadline`
fn write_before(stream: &TcpStream, buf: &[u8], deadline: Instant) -> io::Result<()> {
    crate::server::write_before(stream, buf, deadline)
}

/// Answers an HTTP error with the reason as text, gives back the error for the log. Only our own texts go into the
/// answer, nothing the client sent.
fn refuse(stream: &TcpStream, status: &str, headers: &str, why: &str) -> anyhow::Error {
    let answer = format!(
        "HTTP/1.1 {}\r\n{}Content-Type: text/plain\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}\n",
        status,
        headers,
        why.len() + 1,
        why
    );
    let _ = write_before(stream, answer.as_bytes(), Instant::now() + REFUSE_TIMEOUT);
    anyhow!("refused with {}: {}", status, why)
}

/// Refuses a client over MAX_CLIENTS, without reading its request
pub(crate) fn refuse_busy(stream: &TcpStream) {
    let _ = refuse(
        stream,
        "503 Service Unavailable",
        "Retry-After: 60\r\n",
        "too many clients, try again later",
    );
}

/// Reads the opening request within OPENING_TIMEOUT and answers 101; gives back what the client sent after its
/// request. A request that is not a WebSocket opening gets an HTTP error with the reason.
pub(crate) fn open(stream: &TcpStream) -> Result<Vec<u8>> {
    let deadline = Instant::now() + OPENING_TIMEOUT;
    let mut buf = Vec::with_capacity(1024);
    let mut piece = [0u8; 1024];
    let end = loop {
        if let Some(at) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break at;
        }
        if buf.len() > MAX_OPENING {
            let why = format!("opening request over {} bytes", MAX_OPENING);
            return Err(refuse(stream, "431 Request Header Fields Too Large", "", &why));
        }
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            bail!("no opening request within {} s", OPENING_TIMEOUT.as_secs());
        }
        stream.set_read_timeout(Some(left))?;
        let mut reader = stream;
        match reader.read(&mut piece) {
            Ok(0) => bail!("closed before its opening request"),
            Ok(n) => buf.extend_from_slice(&piece[..n]),
            Err(e) if e.kind() == ErrorKind::Interrupted => (),
            Err(e) if is_timeout(&e) => bail!("no opening request within {} s", OPENING_TIMEOUT.as_secs()),
            Err(e) => return Err(e).context("opening request not read"),
        }
    };

    let head = match std::str::from_utf8(&buf[..end]) {
        Ok(head) => head,
        Err(_) => return Err(refuse(stream, "400 Bad Request", "", "opening request is not text")),
    };
    let mut lines = head.split("\r\n");
    let mut request = lines.next().unwrap_or_default().split(' ');
    let method = request.next();
    let version = request.nth(1);
    if method != Some("GET") || version != Some("HTTP/1.1") {
        return Err(refuse(stream, "400 Bad Request", "", "Electrum over WebSocket only, no other HTTP requests"));
    }
    let (mut upgrade, mut connection, mut version_13, mut key) = (false, false, false, None);
    for line in lines {
        let Some((name, value)) = line.split_once(':') else {
            return Err(refuse(stream, "400 Bad Request", "", "header line without a name"));
        };
        let value = value.trim();
        match name.trim().to_ascii_lowercase().as_str() {
            "upgrade" => upgrade |= has_token(value, "websocket"),
            "connection" => connection |= has_token(value, "upgrade"),
            "sec-websocket-version" => version_13 = value == "13",
            "sec-websocket-key" => key = Some(value),
            _ => (),
        }
    }
    if !upgrade || !connection {
        return Err(refuse(stream, "400 Bad Request", "", "Electrum over WebSocket only, no other HTTP requests"));
    }
    if !version_13 {
        return Err(refuse(
            stream,
            "426 Upgrade Required",
            "Sec-WebSocket-Version: 13\r\n",
            "WebSocket version 13 only",
        ));
    }
    let key = match key {
        Some(key) if valid_key(key) => key,
        _ => return Err(refuse(stream, "400 Bad Request", "", "no valid Sec-WebSocket-Key")),
    };

    let answer = format!(
        "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {}\r\n\r\n",
        accept_key(key)
    );
    write_before(stream, answer.as_bytes(), Instant::now() + OPENING_TIMEOUT).context("opening answer not sent")?;
    Ok(buf.split_off(end + 4))
}

/// Why reading ended: a close frame with this code and text is sent, or the connection broke
enum Fail {
    Close(u16, String),
    Io(io::Error),
}

impl From<io::Error> for Fail {
    fn from(e: io::Error) -> Self {
        Fail::Io(e)
    }
}

fn protocol(why: &str) -> Fail {
    Fail::Close(CLOSE_PROTOCOL, why.to_owned())
}

struct Head {
    fin: bool,
    opcode: u8,
    len: usize,
    mask: [u8; 4],
}

/// Reads the head of one frame of the client. A data frame may add at most `max - used` bytes to its message, a
/// control frame holds at most 125.
fn read_head(reader: &mut impl Read, used: usize, max: usize) -> Result<Head, Fail> {
    let mut head = [0u8; 2];
    reader.read_exact(&mut head)?;
    let fin = head[0] & 0x80 != 0;
    let opcode = head[0] & 0x0F;
    if head[0] & 0x70 != 0 {
        return Err(protocol("reserved bits set, no extension was agreed"));
    }
    if head[1] & 0x80 == 0 {
        return Err(protocol("frame of the client without mask"));
    }
    let len = match head[1] & 0x7F {
        126 => {
            let mut size = [0u8; 2];
            reader.read_exact(&mut size)?;
            u64::from(u16::from_be_bytes(size))
        }
        127 => {
            let mut size = [0u8; 8];
            reader.read_exact(&mut size)?;
            u64::from_be_bytes(size)
        }
        n => u64::from(n),
    };
    if opcode & 0x08 != 0 {
        if !fin || len > 125 {
            return Err(protocol("control frame split or over 125 bytes"));
        }
    } else if len > max.saturating_sub(used) as u64 {
        return Err(Fail::Close(CLOSE_TOO_BIG, format!("request over {} bytes", max)));
    }
    let mut mask = [0u8; 4];
    reader.read_exact(&mut mask)?;
    Ok(Head {
        fin,
        opcode,
        len: len as usize, // at most max or 125
        mask,
    })
}

/// Reads the payload of the frame and adds it unmasked to `data`. `data` grows by doubling, so a message sent in
/// many small frames is not copied again for each.
fn read_payload(reader: &mut impl Read, head: &Head, data: &mut Vec<u8>) -> Result<(), Fail> {
    let start = data.len();
    data.reserve(head.len);
    let read = reader.take(head.len as u64).read_to_end(data)?;
    if read < head.len {
        return Err(Fail::Io(ErrorKind::UnexpectedEof.into()));
    }
    for (i, byte) in data[start..].iter_mut().enumerate() {
        *byte ^= head.mask[i % 4];
    }
    Ok(())
}

/// Reads one frame: the payload of a data frame is added to `message`, the payload of a control frame given back
fn next_frame(reader: &mut impl Read, message: &mut Option<Vec<u8>>, max: usize) -> Result<(Head, Vec<u8>), Fail> {
    let head = read_head(reader, message.as_ref().map_or(0, Vec::len), max)?;
    let mut payload = Vec::new();
    match head.opcode {
        OP_CONTINUE => match message {
            Some(data) => read_payload(reader, &head, data)?,
            None => return Err(protocol("continuation without a message")),
        },
        OP_TEXT | OP_BINARY => {
            if message.is_some() {
                return Err(protocol("new message before the last one ended"));
            }
            read_payload(reader, &head, message.insert(Vec::new()))?;
        }
        OP_CLOSE | OP_PING | OP_PONG => read_payload(reader, &head, &mut payload)?,
        _ => return Err(protocol("unknown opcode")),
    }
    Ok((head, payload))
}

/// The reading thread asks the writer for a close; there is always room for it (see `recv_messages`)
fn close(control: &Sender<Control>, code: u16, why: &str) {
    let _ = control.try_send(Control::Close(code, why.to_owned()));
}

/// Reads the client's messages until it leaves, each whole message goes to `request` (a request over `max` bytes
/// closes the connection). Pings get their pong and a close its close, through the connection's writer: `control`
/// holds 2, a pong is only given while it is empty, so a close always fits.
pub(crate) fn recv_messages(
    stream: &TcpStream,
    early: Vec<u8>,
    max: usize,
    control: &Sender<Control>,
    mut request: impl FnMut(String) -> Result<()>,
) -> Result<()> {
    stream.set_read_timeout(Some(IDLE))?;
    let mut reader = BufReader::new(Cursor::new(early).chain(stream));
    let mut message: Option<Vec<u8>> = None;
    loop {
        let (head, payload) = match next_frame(&mut reader, &mut message, max) {
            Ok(frame) => frame,
            Err(Fail::Close(code, why)) => {
                close(control, code, &why);
                bail!("{}, closed with {}", why, code);
            }
            Err(Fail::Io(e)) if is_timeout(&e) => {
                close(control, CLOSE_NORMAL, &format!("no request for {} s", IDLE.as_secs()));
                return Ok(());
            }
            Err(Fail::Io(e)) if e.kind() == ErrorKind::UnexpectedEof => return Ok(()), // the client left
            Err(Fail::Io(e)) => return Err(e).context("recv failed"),
        };
        match head.opcode {
            OP_CLOSE => {
                close(control, CLOSE_NORMAL, "");
                return Ok(());
            }
            OP_PING => {
                if control.is_empty() {
                    let _ = control.try_send(Control::Pong(payload));
                }
            }
            OP_PONG => (),
            _ if head.fin => {
                let text = match String::from_utf8(message.take().unwrap_or_default()) {
                    Ok(text) => text,
                    Err(_) => {
                        close(control, CLOSE_NOT_UTF8, "request is not UTF-8");
                        bail!("request is not UTF-8, closed with {}", CLOSE_NOT_UTF8);
                    }
                };
                request(text)?;
            }
            _ => (), // more frames of this message follow
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{accept_key, base64, frame_head, next_frame, valid_key, Fail, CLOSE_PROTOCOL, CLOSE_TOO_BIG};

    #[test]
    fn test_accept_key() {
        // RFC 6455 1.3
        assert!(valid_key("dGhlIHNhbXBsZSBub25jZQ=="));
        assert_eq!(accept_key("dGhlIHNhbXBsZSBub25jZQ=="), "s3pPLMBiTxaQ9kYGzzhZRbK+xOo=");
        assert_eq!(base64(b"ab"), "YWI=");
        assert_eq!(base64(b"a"), "YQ==");
    }

    #[test]
    fn test_frame_head() {
        assert_eq!(frame_head(1, 5), [0x81, 5]);
        assert_eq!(frame_head(1, 126), [0x81, 126, 0, 126]);
        assert_eq!(frame_head(1, 65536), [0x81, 127, 0, 0, 0, 0, 0, 1, 0, 0]);
    }

    #[test]
    fn test_next_frame() {
        // RFC 6455 5.7: masked "Hello" in one frame
        let one = [0x81u8, 0x85, 0x37, 0xfa, 0x21, 0x3d, 0x7f, 0x9f, 0x4d, 0x51, 0x58];
        let mut message = None;
        let (head, _) = next_frame(&mut &one[..], &mut message, 100).ok().unwrap();
        assert!(head.fin);
        assert_eq!(message.as_deref(), Some(&b"Hello"[..]));

        // the same in two frames, "Hel" and "lo"
        let two = [
            0x01u8, 0x83, 0x37, 0xfa, 0x21, 0x3d, 0x7f, 0x9f, 0x4d, 0x80, 0x82, 0x37, 0xfa, 0x21, 0x3d, 0x5b, 0x95,
        ];
        let mut reader = &two[..];
        let mut message = None;
        let (head, _) = next_frame(&mut reader, &mut message, 100).ok().unwrap();
        assert!(!head.fin);
        let (head, _) = next_frame(&mut reader, &mut message, 100).ok().unwrap();
        assert!(head.fin);
        assert_eq!(message.as_deref(), Some(&b"Hello"[..]));

        // over the limit, without mask, a continuation without a message
        let full = &mut Some(vec![0; 96]);
        assert!(matches!(next_frame(&mut &one[..], full, 100), Err(Fail::Close(CLOSE_TOO_BIG, _))));
        let bare = [0x81u8, 0x00];
        assert!(matches!(next_frame(&mut &bare[..], &mut None, 100), Err(Fail::Close(CLOSE_PROTOCOL, _))));
        assert!(matches!(next_frame(&mut &two[9..], &mut None, 100), Err(Fail::Close(CLOSE_PROTOCOL, _))));
    }
}
