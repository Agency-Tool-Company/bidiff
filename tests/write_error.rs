//! An error of the output ends the diff. It does not hang.

use bidiff::{DiffParams, simple_diff_chunked_with_params};
use std::io::{self, Write};
use std::sync::mpsc;
use std::time::Duration;

/// Takes the header and refuses the first chunk.
struct FailsAfterHeader(usize);

impl Write for FailsAfterHeader {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0 += buf.len();
        if self.0 > 20 {
            return Err(io::Error::other("the output is gone"));
        }
        Ok(buf.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// The 64-byte blocks have another order, so each 4 MiB chunk has far more matches than the
/// 8192 that its ring holds.
#[test]
fn a_write_error_ends_the_diff_while_the_rings_are_full() {
    let mut x = 0x9E37_79B9_7F4A_7C15_u64;
    let old: Vec<u8> = std::iter::repeat_with(|| {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        x.to_le_bytes()[0]
    })
    .take(32 << 20)
    .collect();
    let mut new = Vec::with_capacity(old.len());
    for pair in old.chunks_exact(128) {
        new.extend_from_slice(&pair[64..]);
        new.extend_from_slice(&pair[..64]);
    }

    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        let params = DiffParams::new(32, Some(4 << 20)).unwrap();
        let result =
            simple_diff_chunked_with_params(&old, &new, &mut FailsAfterHeader(0), &params, 0);
        tx.send(result).unwrap();
    });
    let result = rx
        .recv_timeout(Duration::from_secs(60))
        .expect("the diff hangs after a write error");
    assert_eq!(result.unwrap_err().to_string(), "the output is gone");
}
