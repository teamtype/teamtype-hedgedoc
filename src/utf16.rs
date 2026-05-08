// SPDX-FileCopyrightText: 2026 blinry <mail@blinry.org>
//
// SPDX-License-Identifier: AGPL-3.0-or-later

use anyhow::Result;
/// A TextDelta with UTF-16 positions. Teamtype uses UTF-32 positions elsewhere.
use teamtype::types::{Position, TextDelta, TextOp};

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct TextDelta16(pub Vec<TextOp>);

impl TextDelta16 {
    pub fn retain(&mut self, n: usize) {
        if n != 0 {
            self.0.push(TextOp::Retain(n));
        }
    }

    pub fn insert(&mut self, s: &str) {
        if !s.is_empty() {
            self.0.push(TextOp::Insert(s.to_string()));
        }
    }

    pub fn delete(&mut self, n: usize) {
        if n != 0 {
            self.0.push(TextOp::Delete(n));
        }
    }

    pub fn try_from_32(delta: &TextDelta, content: &str) -> Result<Self> {
        let mut pos = 0;
        let mut result = TextDelta16::default();
        let mut chars = content.chars();
        for op in &delta.0 {
            match op {
                TextOp::Retain(n) => {
                    pos += n;
                    let code_points = chars.by_ref().take(*n);
                    let utf16_length = code_points.map(|c| c.len_utf16()).sum();
                    result.retain(utf16_length);
                }
                TextOp::Insert(s) => {
                    result.insert(s);
                }
                TextOp::Delete(n) => {
                    pos += n;
                    let code_points = chars.by_ref().take(*n);
                    let utf16_length = code_points.map(|c| c.len_utf16()).sum();
                    result.delete(utf16_length);
                }
            }
        }
        Ok(result)
    }

    pub fn try_to_32(&self, content: &str) -> Result<TextDelta> {
        let mut pos16 = 0;
        let mut result = TextDelta::default();
        let mut utf16 = content.encode_utf16();
        for op in &self.0 {
            match op {
                TextOp::Retain(n) => {
                    pos16 += n;
                    let code_units = utf16.by_ref().take(*n);
                    let utf32_length = char::decode_utf16(code_units).count();
                    result.retain(utf32_length);
                }
                TextOp::Insert(s) => {
                    result.insert(s);
                }
                TextOp::Delete(n) => {
                    pos16 += n;
                    let code_units = utf16.by_ref().take(*n);
                    let utf32_length = char::decode_utf16(code_units).count();
                    result.delete(utf32_length);
                }
            }
        }
        Ok(result)
    }
}

// From UTF-16 offset to UTF-32 offset.
pub fn try_from_utf16_offset(n: usize, content: &str) -> Result<usize> {
    let until_n_16: Vec<u16> = content.encode_utf16().take(n).collect();
    if let Ok(until_n) = String::from_utf16(&until_n_16) {
        Ok(until_n.chars().count())
    } else {
        // "Second chance": Is the position inside of a UTF-16 pair?
        let until_n = String::from_utf16(&until_n_16[0..(until_n_16.len() - 1)])?;
        Ok(until_n.chars().count())
    }
}

// From UTF-32 offset to UTF-16 offset.
pub fn try_to_utf16_offset(n: usize, content: &str) -> Result<usize> {
    let until_n: String = content.chars().take(n).collect();
    Ok(until_n.encode_utf16().count())
}

pub fn try_pos_from_utf16_offset(n: usize, content: &str) -> Result<Position> {
    let n32 = try_from_utf16_offset(n, content)?;
    Position::try_from_offset(n32, content)
}

pub fn try_pos_to_utf16_offset(pos: &Position, content: &str) -> Result<usize> {
    let offset = pos.try_to_offset(content)?;
    try_to_utf16_offset(offset, content)
}

#[cfg(test)]
mod tests {
    use super::*;
    use pretty_assertions::assert_eq;

    #[test]
    fn to_32_delete() {
        let mut delta16 = TextDelta16::default();
        delta16.delete(2);

        let content = "🥕";

        let delta32 = delta16.try_to_32(content).unwrap();

        let mut expected32 = TextDelta::default();
        expected32.delete(1);

        assert_eq!(delta32, expected32);
    }

    #[test]
    fn to_32_retain() {
        let mut delta16 = TextDelta16::default();
        delta16.retain(2);
        delta16.insert("🥕");

        let content = "🥕🥕";

        let delta32 = delta16.try_to_32(content).unwrap();

        let mut expected32 = TextDelta::default();
        expected32.retain(1);
        expected32.insert("🥕");

        assert_eq!(delta32, expected32);
    }

    #[test]
    fn from_32_delete() {
        let mut delta = TextDelta::default();
        delta.delete(1);

        let content = "🥕";

        let delta16 = TextDelta16::try_from_32(&delta, content).unwrap();

        let mut expected16 = TextDelta16::default();
        expected16.delete(2);

        assert_eq!(delta16, expected16);
    }

    #[test]
    fn from_32_replace() {
        let mut delta = TextDelta::default();
        delta.insert("x");
        delta.delete(1);

        let content = "🥕";

        let delta16 = TextDelta16::try_from_32(&delta, content).unwrap();

        let mut expected16 = TextDelta16::default();
        expected16.insert("x");
        expected16.delete(2);

        assert_eq!(delta16, expected16);
    }

    #[test]
    fn offset() {
        assert_eq!(try_from_utf16_offset(4, "🥕🥕🥕").unwrap(), 2);
        assert_eq!(try_from_utf16_offset(4, "xxxx").unwrap(), 4);

        assert_eq!(try_to_utf16_offset(3, "x🥕🥕").unwrap(), 5);
    }

    #[test]
    fn offset_quirky() {
        // In "Vim" mode, HedgeDoc can send positions inside of UTF-16 code units.
        // Still report a sensible position.
        assert_eq!(try_from_utf16_offset(1, "🥕").unwrap(), 0);
    }

    #[test]
    fn pos() {
        assert_eq!(
            try_pos_from_utf16_offset(7, "🥕🥕\n🥕🥕").unwrap(),
            Position {
                line: 1,
                character: 1
            }
        );
    }
}
