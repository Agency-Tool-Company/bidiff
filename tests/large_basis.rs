//! A basis above 4 GiB. The files are sparse, so they need little disk.
#![cfg(all(target_os = "linux", target_pointer_width = "64"))]

use bidiff::{DiffParams, patch::read_patch, simple_diff_chunked_with_params};
use memmap2::Mmap;
use std::os::unix::fs::FileExt;

const LINE: usize = 1 << 32;
/// Larger than in production, so the table is 16 MiB and not 4 GiB.
const BLOCK: usize = 4096;

fn noise(len: usize, mut x: u64) -> Vec<u8> {
    (0..len)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x as u8
        })
        .collect()
}

/// A basis of zeros up to 4 GiB + 1 MiB, with `data` at `at`.
fn basis(data: &[u8], at: usize) -> Mmap {
    let file = tempfile::tempfile().unwrap();
    file.set_len((LINE + (1 << 20)) as u64).unwrap();
    file.write_all_at(data, at as u64).unwrap();
    unsafe { Mmap::map(&file) }.unwrap()
}

fn patch_of(old: &[u8], new: &[u8]) -> Vec<u8> {
    let params = DiffParams::new(BLOCK, Some(1 << 20)).unwrap();
    let mut patch = Vec::new();
    simple_diff_chunked_with_params(old, new, &mut patch, &params, 0).unwrap();
    patch
}

/// Check that `patch` rebuilds `new`.
fn applied(old: &[u8], new: &[u8], patch: &[u8]) {
    let parsed = read_patch(patch).unwrap();
    assert_eq!(parsed.new_size, new.len() as u64);
    assert_eq!(parsed.chunks.len(), 1);
    let mut out = vec![0; new.len()];
    bidiff::patch::apply_chunk(&parsed.chunks[0], old, &mut out).unwrap();
    assert!(out == new, "the patch does not rebuild the target");
}

#[test]
fn a_match_above_4_gib_is_found() {
    let data = noise(256 << 10, 7);
    let at = LINE + 5 * BLOCK;
    let old = basis(&data, at);
    let patch = patch_of(&old, &data);
    assert!(patch.len() < 1000, "{} bytes of patch", patch.len());
    applied(&old, &data, &patch);
}

#[test]
fn a_match_across_the_4_gib_line_is_found() {
    let data = noise(256 << 10, 9);
    let old = basis(&data, LINE - 30 * BLOCK);
    // From below the line over it, and from above it only.
    for new in [&data[..], &data[34 * BLOCK..]] {
        let patch = patch_of(&old, new);
        assert!(patch.len() < 1000, "{} bytes of patch", patch.len());
        applied(&old, new, &patch);
    }
}
