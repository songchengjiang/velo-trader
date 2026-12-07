use std::io;

use windows_sys::Win32::{
    Foundation::{HANDLE, INVALID_HANDLE_VALUE},
    System::Console::{
        CONSOLE_MODE, CONSOLE_SCREEN_BUFFER_INFO, ENABLE_ECHO_INPUT, ENABLE_EXTENDED_FLAGS,
        ENABLE_LINE_INPUT, ENABLE_MOUSE_INPUT, ENABLE_PROCESSED_INPUT, ENABLE_QUICK_EDIT_MODE,
        ENABLE_VIRTUAL_TERMINAL_INPUT, GetConsoleMode, GetConsoleScreenBufferInfo, GetStdHandle,
        INPUT_RECORD, KEY_EVENT, KEY_EVENT_RECORD, LEFT_ALT_PRESSED, LEFT_CTRL_PRESSED,
        PeekConsoleInputW, RIGHT_ALT_PRESSED, RIGHT_CTRL_PRESSED, ReadConsoleInputW, STD_HANDLE,
        STD_INPUT_HANDLE, STD_OUTPUT_HANDLE, SetConsoleMode,
    },
};

use super::Key;

const MAX_INPUT_RECORDS: usize = 32;
const VK_BACK: u16 = 0x08;
const VK_RETURN: u16 = 0x0d;
const VK_ESCAPE: u16 = 0x1b;
const VK_C: u16 = b'C' as u16;

pub(in crate::strategy_watch) struct Keyboard {
    input: HANDLE,
    original_mode: CONSOLE_MODE,
    high_surrogate: Option<u16>,
    repeat: Option<(Key, u16)>,
}

impl Keyboard {
    pub(in crate::strategy_watch) fn enter() -> io::Result<Self> {
        let input = standard_handle(STD_INPUT_HANDLE)?;
        let mut original_mode = 0;
        // SAFETY: The process owns the standard handle and the mode pointer is writable.
        if unsafe { GetConsoleMode(input, &mut original_mode) } == 0 {
            return Err(io::Error::last_os_error());
        }
        // Processed input sends Ctrl+C to the process instead of delivering its key record.
        // ReadConsoleInputW needs native key records rather than VT input sequences.
        let mode = (original_mode | ENABLE_EXTENDED_FLAGS)
            & !(ENABLE_ECHO_INPUT
                | ENABLE_LINE_INPUT
                | ENABLE_MOUSE_INPUT
                | ENABLE_PROCESSED_INPUT
                | ENABLE_QUICK_EDIT_MODE
                | ENABLE_VIRTUAL_TERMINAL_INPUT);
        // SAFETY: The process owns the console input handle used above.
        if unsafe { SetConsoleMode(input, mode) } == 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(Self {
            input,
            original_mode,
            high_surrogate: None,
            repeat: None,
        })
    }

    pub(in crate::strategy_watch) fn read(&mut self) -> io::Result<Option<Key>> {
        if let Some((key, remaining)) = self.repeat.take() {
            if remaining > 1 {
                self.repeat = Some((key, remaining - 1));
            }
            return Ok(Some(key));
        }

        for _ in 0..MAX_INPUT_RECORDS {
            let mut record = INPUT_RECORD::default();
            let mut count = 0;
            // SAFETY: The output pointers refer to valid writable buffers for one record.
            if unsafe { PeekConsoleInputW(self.input, &mut record, 1, &mut count) } == 0 {
                return Err(io::Error::last_os_error());
            }
            if count == 0 {
                return Ok(None);
            }
            // SAFETY: The pointers remain valid and this is the only watch input reader.
            if unsafe { ReadConsoleInputW(self.input, &mut record, 1, &mut count) } == 0 {
                return Err(io::Error::last_os_error());
            }
            if count == 0 || u32::from(record.EventType) != KEY_EVENT {
                continue;
            }
            // SAFETY: The record discriminant identifies the populated union member.
            let event = unsafe { record.Event.KeyEvent };
            if event.bKeyDown == 0 {
                continue;
            }
            if let Some(key) = decode_key(event, &mut self.high_surrogate) {
                if event.wRepeatCount > 1 {
                    self.repeat = Some((key, event.wRepeatCount - 1));
                }
                return Ok(Some(key));
            }
        }
        Ok(None)
    }
}

impl Drop for Keyboard {
    fn drop(&mut self) {
        // SAFETY: The borrowed standard handle remains owned by the process.
        unsafe { SetConsoleMode(self.input, self.original_mode) };
    }
}

pub(in crate::strategy_watch) fn size() -> io::Result<(u16, u16)> {
    let output = standard_handle(STD_OUTPUT_HANDLE)?;
    let mut info = CONSOLE_SCREEN_BUFFER_INFO::default();
    // SAFETY: The process owns the standard output handle and the info pointer is writable.
    if unsafe { GetConsoleScreenBufferInfo(output, &mut info) } == 0 {
        return Err(io::Error::last_os_error());
    }
    let window = info.srWindow;
    let extent = |start: i16, end: i16| {
        u16::try_from(i32::from(end) - i32::from(start) + 1)
            .ok()
            .filter(|extent| *extent > 0)
    };
    let (Some(columns), Some(rows)) = (
        extent(window.Left, window.Right),
        extent(window.Top, window.Bottom),
    ) else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Invalid console window size",
        ));
    };
    Ok((columns, rows))
}

fn standard_handle(which: STD_HANDLE) -> io::Result<HANDLE> {
    // SAFETY: The caller supplies a defined standard-handle selector.
    let handle = unsafe { GetStdHandle(which) };
    if handle == INVALID_HANDLE_VALUE {
        return Err(io::Error::last_os_error());
    }
    if handle.is_null() {
        return Err(io::Error::new(
            io::ErrorKind::NotConnected,
            "No Windows console handle",
        ));
    }
    Ok(handle)
}

fn decode_key(event: KEY_EVENT_RECORD, high_surrogate: &mut Option<u16>) -> Option<Key> {
    // SAFETY: ReadConsoleInputW initializes the Unicode member of a keyboard event.
    let unit = unsafe { event.uChar.UnicodeChar };
    let control = event.dwControlKeyState & (LEFT_CTRL_PRESSED | RIGHT_CTRL_PRESSED) != 0;
    let alt = event.dwControlKeyState & (LEFT_ALT_PRESSED | RIGHT_ALT_PRESSED) != 0;
    let special = match event.wVirtualKeyCode {
        _ if unit == 3 || (event.wVirtualKeyCode == VK_C && control && !alt) => {
            Some(Key::Interrupt)
        }
        VK_RETURN => Some(Key::Enter),
        VK_BACK => Some(Key::Backspace),
        VK_ESCAPE => Some(Key::Escape),
        _ => None,
    };
    if special.is_some() {
        *high_surrogate = None;
        return special;
    }
    match unit {
        0 => None,
        0xd800..=0xdbff => {
            *high_surrogate = Some(unit);
            None
        }
        0xdc00..=0xdfff => {
            let high = high_surrogate.take()?;
            char::decode_utf16([high, unit])
                .next()?
                .ok()
                .map(Key::Character)
        }
        _ => {
            *high_surrogate = None;
            char::from_u32(u32::from(unit))
                .filter(|character| !character.is_control())
                .map(Key::Character)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn windows_keys_preserve_unicode_and_distinguish_control_keys() {
        let event = |vk, unit, state| KEY_EVENT_RECORD {
            wVirtualKeyCode: vk,
            uChar: windows_sys::Win32::System::Console::KEY_EVENT_RECORD_0 { UnicodeChar: unit },
            dwControlKeyState: state,
            ..KEY_EVENT_RECORD::default()
        };
        let mut high = None;
        assert!(decode_key(event(0x25, 0, 0), &mut high).is_none());
        assert!(decode_key(event(u16::from(b'H'), 8, LEFT_CTRL_PRESSED), &mut high).is_none());
        assert!(matches!(
            decode_key(event(VK_BACK, 8, 0), &mut high),
            Some(Key::Backspace)
        ));
        assert!(matches!(
            decode_key(event(VK_C, 0, LEFT_CTRL_PRESSED), &mut high),
            Some(Key::Interrupt)
        ));
        assert!(matches!(
            decode_key(event(u16::from(b'Q'), u16::from(b'q'), 0), &mut high),
            Some(Key::Character('q'))
        ));
        let mut units = [0; 2];
        '🧪'.encode_utf16(&mut units);
        assert!(decode_key(event(0, units[0], 0), &mut high).is_none());
        assert!(matches!(
            decode_key(event(0, units[1], 0), &mut high),
            Some(Key::Character('🧪'))
        ));
    }
}
