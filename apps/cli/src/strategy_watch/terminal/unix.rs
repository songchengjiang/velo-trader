use std::{
    collections::VecDeque,
    io,
    mem::MaybeUninit,
    time::{Duration, Instant},
};

use super::Key;

const INPUT_BYTES: usize = 64;
const ESCAPE_DELAY: Duration = Duration::from_millis(40);

pub(in crate::strategy_watch) struct Keyboard {
    original: libc::termios,
    keys: KeyBuffer,
}

impl Keyboard {
    pub(in crate::strategy_watch) fn enter() -> io::Result<Self> {
        let mut original = MaybeUninit::<libc::termios>::uninit();
        // SAFETY: original points to the full output storage for tcgetattr.
        if unsafe { libc::tcgetattr(libc::STDIN_FILENO, original.as_mut_ptr()) } != 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: the successful tcgetattr call initialized original.
        let original = unsafe { original.assume_init() };
        let mut mode = original;
        mode.c_lflag &= !(libc::ICANON | libc::ECHO);
        mode.c_cc[libc::VMIN] = 0;
        mode.c_cc[libc::VTIME] = 0;
        // SAFETY: mode holds initialized terminal attributes for stdin.
        if unsafe { libc::tcsetattr(libc::STDIN_FILENO, libc::TCSANOW, &mode) } != 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(Self {
            original,
            keys: KeyBuffer::default(),
        })
    }

    pub(in crate::strategy_watch) fn read(&mut self) -> io::Result<Option<Key>> {
        if let Some(key) = self.keys.next(false) {
            return Ok(Some(key));
        }
        let mut bytes = [0; INPUT_BYTES];
        // SAFETY: bytes is writable for the requested length. VMIN/VTIME make the read immediate.
        let count =
            unsafe { libc::read(libc::STDIN_FILENO, bytes.as_mut_ptr().cast(), bytes.len()) };
        if count < 0 {
            let error = io::Error::last_os_error();
            if !matches!(
                error.kind(),
                io::ErrorKind::Interrupted | io::ErrorKind::WouldBlock
            ) {
                return Err(error);
            }
        } else {
            self.keys
                .bytes
                .extend(bytes[..count as usize].iter().copied());
        }
        Ok(self.keys.next(true))
    }
}

impl Drop for Keyboard {
    fn drop(&mut self) {
        // SAFETY: original was read from the same terminal before entering raw input mode.
        unsafe { libc::tcsetattr(libc::STDIN_FILENO, libc::TCSANOW, &self.original) };
    }
}

pub(in crate::strategy_watch) fn size() -> io::Result<(u16, u16)> {
    let mut dimensions = MaybeUninit::<libc::winsize>::uninit();
    // SAFETY: TIOCGWINSZ writes a winsize to the provided storage.
    if unsafe {
        libc::ioctl(
            libc::STDOUT_FILENO,
            libc::TIOCGWINSZ,
            dimensions.as_mut_ptr(),
        )
    } != 0
    {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: the successful ioctl initialized dimensions.
    let dimensions = unsafe { dimensions.assume_init() };
    if dimensions.ws_col == 0 || dimensions.ws_row == 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Missing terminal dimensions",
        ));
    }
    Ok((dimensions.ws_col, dimensions.ws_row))
}

#[derive(Default)]
struct KeyBuffer {
    bytes: VecDeque<u8>,
    escape_started: Option<Instant>,
}

impl KeyBuffer {
    fn next(&mut self, expire_escape: bool) -> Option<Key> {
        while let Some(&first) = self.bytes.front() {
            if first == 0x1b {
                // Terminals encode navigation and function keys as CSI or SS3 sequences.
                let sequence = matches!(self.bytes.get(1), Some(b'[' | b'O'));
                if sequence {
                    let end = self
                        .bytes
                        .iter()
                        .enumerate()
                        .skip(2)
                        .find(|(_, byte)| !(0x20..=0x3f).contains(*byte));
                    if let Some((index, &last)) = end {
                        let consumed = index + usize::from((0x40..=0x7e).contains(&last));
                        self.bytes.drain(..consumed);
                        self.escape_started = None;
                        continue;
                    }
                }
                if sequence || self.bytes.len() == 1 {
                    let started = self.escape_started.get_or_insert_with(Instant::now);
                    if self.bytes.len() < INPUT_BYTES
                        && (!expire_escape || started.elapsed() < ESCAPE_DELAY)
                    {
                        return None;
                    }
                    if sequence {
                        self.bytes.clear();
                        self.escape_started = None;
                        continue;
                    }
                }
                self.bytes.pop_front();
                self.escape_started = None;
                return Some(Key::Escape);
            }
            if first.is_ascii() {
                self.bytes.pop_front();
                let key = match first {
                    0x03 => Key::Interrupt,
                    0x08 | 0x7f => Key::Backspace,
                    b'\r' | b'\n' => Key::Enter,
                    b' '..=b'~' => Key::Character(char::from(first)),
                    _ => continue,
                };
                return Some(key);
            }

            let width = match first {
                0xc2..=0xdf => 2,
                0xe0..=0xef => 3,
                0xf0..=0xf4 => 4,
                _ => {
                    self.bytes.pop_front();
                    continue;
                }
            };
            if self
                .bytes
                .iter()
                .skip(1)
                .take(width - 1)
                .any(|byte| *byte & 0xc0 != 0x80)
            {
                self.bytes.pop_front();
                continue;
            }
            if self.bytes.len() < width {
                return None;
            }
            let mut bytes = [0; 4];
            for (byte, queued) in bytes.iter_mut().zip(self.bytes.drain(..width)) {
                *byte = queued;
            }
            if let Ok(text) = std::str::from_utf8(&bytes[..width])
                && let Some(character) = text
                    .chars()
                    .next()
                    .filter(|character| !character.is_control())
            {
                return Some(Key::Character(character));
            }
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decodes_split_utf8_and_keeps_editing_keys() {
        let mut keys = KeyBuffer::default();
        let mut utf8 = [0; 4];
        let utf8 = '\u{4e0a}'.encode_utf8(&mut utf8).as_bytes();
        keys.bytes.push_back(utf8[0]);
        assert!(keys.next(true).is_none());
        keys.bytes.extend(utf8[1..].iter().copied());
        keys.bytes.extend(b"\x7f\r\x03".iter().copied());
        assert!(matches!(keys.next(true), Some(Key::Character('\u{4e0a}'))));
        assert!(matches!(keys.next(true), Some(Key::Backspace)));
        assert!(matches!(keys.next(true), Some(Key::Enter)));
        assert!(matches!(keys.next(true), Some(Key::Interrupt)));
    }

    #[test]
    fn distinguishes_standalone_escape_from_navigation_sequences() {
        let mut keys = KeyBuffer::default();
        keys.bytes.push_back(0x1b);
        assert!(keys.next(false).is_none());
        keys.bytes.extend(b"[1;5D\x1bOHq".iter().copied());
        assert!(matches!(keys.next(true), Some(Key::Character('q'))));
        keys.bytes.push_back(0x1b);
        assert!(keys.next(false).is_none());
        keys.escape_started = Some(Instant::now() - ESCAPE_DELAY);
        assert!(matches!(keys.next(true), Some(Key::Escape)));
        assert!(keys.next(true).is_none());
    }
}
