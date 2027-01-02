//! Byte sizes as people write them (`512M`, `1.5G`).

use std::fmt;

/// A rejected memory-size value, such as an invalid `--memory-limit` or
/// `--*-cache-size` flag.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SizeError {
    Empty,
    InvalidNumber,
    UnknownSuffix,
    Overflow,
}
impl fmt::Display for SizeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Empty => "empty memory size string",
            Self::InvalidNumber => "invalid memory size number",
            Self::UnknownSuffix => "unknown memory size suffix: expected K, M, G, or T",
            Self::Overflow => "memory size arithmetic overflow or value too large",
        })
    }
}
impl std::error::Error for SizeError {}

/// Parse binary K/M/G/T sizes. Decimal fractions require a suffix and truncate
/// to whole bytes. The numeric component is bounded to 39 characters; all arithmetic is checked.
pub fn parse_memory_size(input: &str) -> Result<usize, SizeError> {
    let input = input.trim();
    let last = *input.as_bytes().last().ok_or(SizeError::Empty)?;
    let (number, multiplier, has_suffix) = if last.is_ascii_digit() {
        (input, 1_u128, false)
    } else {
        let multiplier = match last.to_ascii_uppercase() {
            b'K' => 1_u128 << 10,
            b'M' => 1_u128 << 20,
            b'G' => 1_u128 << 30,
            b'T' => 1_u128 << 40,
            _ => return Err(SizeError::UnknownSuffix),
        };
        (&input[..input.len() - 1], multiplier, true)
    };
    if number.len() > 39 {
        return Err(SizeError::Overflow);
    }
    let bytes = if let Some((whole, fraction)) = number.split_once('.') {
        if !has_suffix || fraction.is_empty() {
            return Err(SizeError::InvalidNumber);
        }
        let whole = if whole.is_empty() { 0 } else { decimal(whole)? };
        let fraction_value = decimal(fraction)?;
        let digits = u32::try_from(fraction.len()).map_err(|_| SizeError::Overflow)?;
        let divisor = 10_u128.checked_pow(digits).ok_or(SizeError::Overflow)?;
        whole
            .checked_mul(multiplier)
            .and_then(|n| {
                fraction_value
                    .checked_mul(multiplier)
                    .and_then(|v| n.checked_add(v / divisor))
            })
            .ok_or(SizeError::Overflow)?
    } else {
        decimal(number)?
            .checked_mul(multiplier)
            .ok_or(SizeError::Overflow)?
    };
    usize::try_from(bytes).map_err(|_| SizeError::Overflow)
}

fn decimal(input: &str) -> Result<u128, SizeError> {
    if input.is_empty() {
        return Err(SizeError::InvalidNumber);
    }
    input.bytes().try_fold(0_u128, |value, digit| {
        if !digit.is_ascii_digit() {
            return Err(SizeError::InvalidNumber);
        }
        value
            .checked_mul(10)
            .and_then(|v| v.checked_add(u128::from(digit - b'0')))
            .ok_or(SizeError::Overflow)
    })
}
