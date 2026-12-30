use tempfile::tempdir;

use super::*;

#[test]
fn cursor_serves_overlapping_windows_without_moving_backwards_wrongly() {
    let dir = tempdir().expect("dir");
    let path = dir.path().join("f");
    std::fs::write(&path, b"0123456789").expect("write");
    let file = File::open(&path).expect("open");
    let mut cursor = SegmentCursor::new(&file);

    assert_eq!(cursor.slice_at(0, 4).expect("read"), b"0123");
    assert_eq!(cursor.slice_at(4, 4).expect("read"), b"4567");
    // Re-reading an earlier position must still be correct.
    assert_eq!(cursor.slice_at(1, 3).expect("read"), b"123");
    // Past the end returns fewer bytes than asked for.
    assert_eq!(cursor.slice_at(8, 8).expect("read"), b"89");
    assert!(cursor.slice_at(50, 4).expect("read").is_empty());
}

#[test]
fn read_ahead_stops_at_its_bound_but_a_wider_ask_reads_past_it() {
    let dir = tempdir().expect("dir");
    let path = dir.path().join("f");
    std::fs::write(&path, b"0123456789").expect("write");
    let file = File::open(&path).expect("open");
    let mut cursor = SegmentCursor::new(&file).reading_ahead_to(4);

    assert_eq!(cursor.slice_at(0, 2).expect("read"), b"01");
    assert_eq!(cursor.buf.len(), 4);
    // A record spanning the bound is read whole.
    assert_eq!(cursor.slice_at(2, 6).expect("read"), b"234567");
    // Past the bound, a read is exactly what is asked for.
    assert_eq!(cursor.slice_at(8, 1).expect("read"), b"8");
    assert_eq!(cursor.buf.len(), 1);
}

#[test]
fn a_reused_window_never_shows_another_files_bytes() {
    let dir = tempdir().expect("dir");
    let long = dir.path().join("long");
    let short = dir.path().join("short");
    std::fs::write(&long, vec![b'x'; READ_CHUNK_BYTES]).expect("write");
    std::fs::write(&short, b"abc").expect("write");
    {
        let file = File::open(&long).expect("open");
        let mut cursor = SegmentCursor::new(&file);
        assert_eq!(cursor.slice_at(0, 8).expect("read").len(), 8);
    }
    let file = File::open(&short).expect("open");
    let mut cursor = SegmentCursor::new(&file);
    assert!(
        cursor.spare_capacity() >= READ_CHUNK_BYTES,
        "the window is reused"
    );
    assert_eq!(cursor.slice_at(0, 8).expect("read"), b"abc");
    assert!(cursor.slice_at(3, 4).expect("read").is_empty());
}

#[test]
fn an_oversized_window_is_not_kept() {
    let dir = tempdir().expect("dir");
    let path = dir.path().join("f");
    std::fs::write(&path, vec![1u8; READ_CHUNK_BYTES * 2]).expect("write");
    let file = File::open(&path).expect("open");
    drop(SegmentCursor::new(&file));
    {
        let mut cursor = SegmentCursor::new(&file);
        assert_eq!(
            cursor
                .slice_at(0, READ_CHUNK_BYTES * 2)
                .expect("read")
                .len(),
            READ_CHUNK_BYTES * 2
        );
    }
    let cursor = SegmentCursor::new(&file);
    assert!(cursor.spare_capacity() <= READ_CHUNK_BYTES);
}

#[test]
fn bytes_at_slices_share_the_read_window_without_copying() {
    let dir = tempdir().expect("dir");
    let path = dir.path().join("f");
    let data: Vec<u8> = (0..READ_CHUNK_BYTES * 2).map(|i| (i % 251) as u8).collect();
    std::fs::write(&path, &data).expect("write");
    let file = File::open(&path).expect("open");
    let mut cursor = SegmentCursor::new(&file);

    let first = cursor.bytes_at(0, 16).expect("first");
    let second = cursor.bytes_at(16, 16).expect("second");
    assert_eq!(&first[..], &data[0..16]);
    assert_eq!(&second[..], &data[16..32]);
    // Both slices point directly into the same frozen read window.
    assert_eq!(
        second.as_ptr() as usize - first.as_ptr() as usize,
        16,
        "adjacent bytes_at calls within one window share backing storage"
    );

    // Refilling past the window while `first` is still held must not clobber `first`.
    let later = cursor
        .bytes_at(READ_CHUNK_BYTES as u64 + 8, 32)
        .expect("later");
    assert_eq!(
        &later[..],
        &data[READ_CHUNK_BYTES + 8..READ_CHUNK_BYTES + 40]
    );
    assert_eq!(&first[..], &data[0..16]);
}
