//! Bytes of a stream, decoded to text as they arrive, never splitting a character.
//!
//! A command writes bytes in chunks that fall wherever the kernel's buffer ended, so a
//! three-byte character can arrive as one byte and two. Each stream therefore keeps the
//! incomplete tail of a character until the rest of it arrives, exactly as pots' own
//! `StreamDecoder` does — otherwise a model reading the output would see `�` where the
//! command wrote something.

/// One stream's decoder: the bytes of a character split across chunks are held, not lost.
#[derive(Debug, Default)]
pub struct StreamDecoder {
    pending: Vec<u8>,
}

impl StreamDecoder {
    /// The text these bytes completed, holding back an unfinished character.
    pub fn push(&mut self, bytes: &[u8]) -> String {
        self.pending.extend_from_slice(bytes);
        self.decode(false)
    }

    /// The text left in the decoder, once the stream has ended.
    pub fn finish(&mut self) -> String {
        self.decode(true)
    }

    fn decode(&mut self, end: bool) -> String {
        let mut text = String::new();
        loop {
            match std::str::from_utf8(&self.pending) {
                Ok(all) => {
                    text.push_str(all);
                    self.pending.clear();
                    return text;
                }
                Err(error) => {
                    let valid = error.valid_up_to();
                    if valid > 0 {
                        text.push_str(
                            std::str::from_utf8(&self.pending[..valid])
                                .expect("the error says this part is valid"),
                        );
                        self.pending.drain(..valid);
                    }
                    match error.error_len() {
                        // One replacement character for the maximal invalid subpart, as the
                        // WHATWG decoder writes it.
                        Some(length) => {
                            text.push('\u{fffd}');
                            self.pending.drain(..length);
                        }
                        None => {
                            if end {
                                text.push('\u{fffd}');
                                self.pending.clear();
                            }
                            return text;
                        }
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::StreamDecoder;

    #[test]
    fn a_character_split_across_chunks_survives() {
        let mut decoder = StreamDecoder::default();
        let bytes = "héllo".as_bytes();
        assert_eq!(decoder.push(&bytes[..2]), "h");
        assert_eq!(decoder.push(&bytes[2..]), "éllo");
        assert_eq!(decoder.finish(), "");
    }

    #[test]
    fn invalid_bytes_become_one_replacement_each() {
        let mut decoder = StreamDecoder::default();
        assert_eq!(decoder.push(&[b'a', 0xff, b'b']), "a\u{fffd}b");
        assert_eq!(decoder.finish(), "");
    }

    #[test]
    fn a_trailing_partial_character_is_replaced_at_the_end() {
        let mut decoder = StreamDecoder::default();
        assert_eq!(decoder.push(&[b'a', 0xc3]), "a");
        assert_eq!(decoder.finish(), "\u{fffd}");
    }
}
