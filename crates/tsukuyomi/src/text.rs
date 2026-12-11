//! Cutting text to what a prompt, a log line or a tool answer can carry.
//!
//! Cut on a character boundary and ended with an ellipsis, so whoever reads it knows it was
//! cut rather than said.

/// `text` cut to `chars` characters, ending in `…` when it had more.
pub fn cut(text: &str, chars: usize) -> String {
    if text.chars().count() <= chars {
        return text.to_string();
    }
    let mut kept: String = text.chars().take(chars.saturating_sub(1)).collect();
    kept.push('…');
    kept
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_text_that_fits_is_left_alone() {
        assert_eq!(cut("deploy it", 40), "deploy it");
    }

    #[test]
    fn a_cut_is_on_a_character_boundary_and_says_so() {
        // Two characters, and the ellipsis is the second: a byte slice would panic here.
        assert_eq!(cut("部署完成", 2), "部…");
        assert_eq!(cut("abcdef", 4), "abc…");
    }
}
