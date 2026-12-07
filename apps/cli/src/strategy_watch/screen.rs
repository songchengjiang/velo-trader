use std::{
    env,
    io::{self, IsTerminal, Write},
    time::Duration,
};

use tokio::{
    sync::watch,
    time::{self, MissedTickBehavior},
};
use unicode_width::UnicodeWidthChar;

use super::{
    terminal::{self, Key, Keyboard},
    write_stdout,
};

const KEY_POLL_INTERVAL: Duration = Duration::from_millis(20);
const CURSOR_BLINK_INTERVAL: Duration = Duration::from_millis(500);
const MAX_COMMAND_BYTES: usize = 4096;
const SHOW_CURSOR: &[u8] = b"\x1b[?25h";
const HIDE_CURSOR: &[u8] = b"\x1b[?25l";

pub(super) struct WatchScreen {
    keyboard: Keyboard,
    #[cfg(windows)]
    _console_mode: super::console::VirtualTerminal,
}

impl WatchScreen {
    pub(super) fn enter() -> io::Result<Option<Self>> {
        if !io::stdin().is_terminal()
            || !io::stdout().is_terminal()
            || env::var_os("TERM").as_deref() == Some("dumb".as_ref())
        {
            return Ok(None);
        }
        #[cfg(windows)]
        let Some(console_mode) = super::console::VirtualTerminal::enable() else {
            return Ok(None);
        };
        let Ok(keyboard) = Keyboard::enter() else {
            return Ok(None);
        };
        let screen = Self {
            keyboard,
            #[cfg(windows)]
            _console_mode: console_mode,
        };
        write_stdout(b"\x1b[?1049h\x1b[6 q\x1b[?25l")?;
        Ok(Some(screen))
    }

    pub(super) async fn run(&mut self, mut snapshots: watch::Receiver<String>) -> io::Result<()> {
        let mut key_poll = time::interval(KEY_POLL_INTERVAL);
        key_poll.set_missed_tick_behavior(MissedTickBehavior::Skip);
        let mut blink = time::interval(CURSOR_BLINK_INTERVAL);
        blink.set_missed_tick_behavior(MissedTickBehavior::Skip);
        let mut input = CommandLine::default();
        let mut cursor_visible = false;
        let mut size = terminal::size().unwrap_or((80, 24));
        let mut displayed = String::new();
        draw_frame(&displayed, size, &input, cursor_visible)?;

        loop {
            tokio::select! {
                _ = key_poll.tick() => {
                    match self.poll_keys(&mut input)? {
                        KeyEffect::Exit => return Ok(()),
                        KeyEffect::Redraw => {
                            cursor_visible = input.draft.is_some();
                            blink.reset();
                            let mut output = Vec::new();
                            write_prompt(&mut output, size, &input, cursor_visible)?;
                            write_stdout(&output)?;
                        }
                        KeyEffect::None => {}
                    }
                }
                update = snapshots.changed() => {
                    if update.is_err() {
                        return Ok(());
                    }
                    let next_size = terminal::size().unwrap_or(size);
                    let snapshot = snapshots.borrow_and_update();
                    if next_size != size || *snapshot != displayed {
                        size = next_size;
                        displayed.clone_from(&snapshot);
                        draw_frame(&displayed, size, &input, cursor_visible)?;
                    }
                }
                _ = blink.tick(), if input.draft.is_some() => {
                    cursor_visible = !cursor_visible;
                    write_stdout(cursor_sequence(cursor_visible))?;
                }
            }
        }
    }

    fn poll_keys(&mut self, input: &mut CommandLine) -> io::Result<KeyEffect> {
        let mut effect = KeyEffect::None;
        for _ in 0..32 {
            let Some(key) = self.keyboard.read()? else {
                break;
            };
            match input.key(key) {
                KeyEffect::Exit => return Ok(KeyEffect::Exit),
                KeyEffect::Redraw => effect = KeyEffect::Redraw,
                KeyEffect::None => {}
            }
        }
        Ok(effect)
    }
}

impl Drop for WatchScreen {
    fn drop(&mut self) {
        let _ = write_stdout(b"\x1b[?1049l\x1b[0 q\x1b[?25h");
    }
}

#[derive(Default)]
struct CommandLine {
    draft: Option<String>,
    unknown_command: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum KeyEffect {
    None,
    Redraw,
    Exit,
}

impl CommandLine {
    fn key(&mut self, key: Key) -> KeyEffect {
        match (&mut self.draft, key) {
            (_, Key::Interrupt) | (None, Key::Character('q' | 'Q')) => KeyEffect::Exit,
            (None, Key::Character(':')) => {
                self.draft = Some(String::new());
                self.unknown_command = false;
                KeyEffect::Redraw
            }
            (Some(_), Key::Escape) => {
                self.draft = None;
                KeyEffect::Redraw
            }
            (Some(draft), Key::Enter) => {
                let command = draft.trim();
                if matches!(command, "q" | "quit") {
                    return KeyEffect::Exit;
                }
                self.unknown_command = !command.is_empty();
                self.draft = None;
                KeyEffect::Redraw
            }
            (Some(draft), Key::Backspace) => {
                if draft.pop().is_some() {
                    KeyEffect::Redraw
                } else {
                    KeyEffect::None
                }
            }
            (Some(draft), Key::Character(ch))
                if !ch.is_control() && draft.len() + ch.len_utf8() <= MAX_COMMAND_BYTES =>
            {
                draft.push(ch);
                KeyEffect::Redraw
            }
            _ => KeyEffect::None,
        }
    }
}

fn draw_frame(
    status: &str,
    size: (u16, u16),
    input: &CommandLine,
    cursor_visible: bool,
) -> io::Result<()> {
    let mut output = Vec::new();
    write_frame(&mut output, status, size, input, cursor_visible)?;
    write_stdout(&output)
}

fn write_frame(
    output: &mut impl Write,
    status: &str,
    size: (u16, u16),
    input: &CommandLine,
    cursor_visible: bool,
) -> io::Result<()> {
    let (columns, rows) = size;
    let width = usize::from(columns.saturating_sub(1));
    let mut available_rows = rows.saturating_sub(1);
    output.write_all(b"\x1b[?25l\x1b[H")?;
    'status: for line in status.lines() {
        let mut remaining = line;
        loop {
            if available_rows == 0 || width == 0 {
                break 'status;
            }
            let end = prefix_end(remaining, width);
            if end == 0 && !remaining.is_empty() {
                remaining = &remaining[remaining.chars().next().unwrap().len_utf8()..];
                output.write_all(b"?")?;
            } else {
                let (visible, rest) = remaining.split_at(end);
                output.write_all(visible.as_bytes())?;
                remaining = rest;
            }
            output.write_all(b"\x1b[K\r\n")?;
            available_rows -= 1;
            if remaining.is_empty() {
                break;
            }
        }
    }
    output.write_all(b"\x1b[J")?;
    write_prompt(output, size, input, cursor_visible)
}

fn write_prompt(
    output: &mut impl Write,
    (columns, rows): (u16, u16),
    input: &CommandLine,
    cursor_visible: bool,
) -> io::Result<()> {
    let width = usize::from(columns.saturating_sub(1));
    write!(output, "\x1b[{rows};1H\x1b[2K")?;
    if let Some(draft) = &input.draft
        && width > 0
    {
        let start = suffix_start(draft, width - 1);
        write!(output, ":{}", &draft[start..])?;
    } else {
        let hint = if input.unknown_command {
            "Unknown watch command.  : Command  q Exit"
        } else {
            "q Exit   : Command   Ctrl+C Exit"
        };
        output.write_all(&hint.as_bytes()[..prefix_end(hint, width)])?;
    }
    output.write_all(cursor_sequence(cursor_visible))
}

fn prefix_end(value: &str, width: usize) -> usize {
    let mut remaining = width;
    for (index, ch) in value.char_indices() {
        let Some(next) = remaining.checked_sub(ch.width().unwrap_or_default()) else {
            return index;
        };
        remaining = next;
    }
    value.len()
}

fn suffix_start(value: &str, width: usize) -> usize {
    let mut remaining = width;
    for (index, ch) in value.char_indices().rev() {
        let Some(next) = remaining.checked_sub(ch.width().unwrap_or_default()) else {
            return index + ch.len_utf8();
        };
        remaining = next;
    }
    0
}

fn cursor_sequence(visible: bool) -> &'static [u8] {
    if visible { SHOW_CURSOR } else { HIDE_CURSOR }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn watch_keys_exit_or_edit_only_in_the_active_mode() {
        let mut input = CommandLine::default();
        assert_eq!(input.key(Key::Character('q')), KeyEffect::Exit);
        assert_eq!(input.key(Key::Character(':')), KeyEffect::Redraw);
        assert_eq!(input.key(Key::Character('q')), KeyEffect::Redraw);
        assert_eq!(input.key(Key::Enter), KeyEffect::Exit);
        assert_eq!(input.key(Key::Backspace), KeyEffect::Redraw);
        assert_eq!(input.draft.as_deref(), Some(""));
        assert_eq!(input.key(Key::Escape), KeyEffect::Redraw);
        assert!(input.draft.is_none());
        assert_eq!(input.key(Key::Interrupt), KeyEffect::Exit);
    }

    #[test]
    fn status_redraw_preserves_the_draft_and_reserves_the_last_row() {
        let input = CommandLine {
            draft: Some("filter BTC".into()),
            ..Default::default()
        };
        for status in ["running", "paused\na long second row\ntruncated"] {
            let mut output = Vec::new();
            write_frame(&mut output, status, (15, 4), &input, true).unwrap();
            let rendered = String::from_utf8(output).unwrap();
            assert!(rendered.contains(status.lines().next().unwrap()));
            assert!(!rendered.contains("truncated"));
            assert!(rendered.ends_with("\x1b[4;1H\x1b[2K:filter BTC\x1b[?25h"));
        }
        assert_eq!(&"filter 价格"[suffix_start("filter 价格", 5)..], " 价格");
    }
}
