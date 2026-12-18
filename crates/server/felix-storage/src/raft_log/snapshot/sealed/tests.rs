use super::*;
use crate::encryption::Keyring;
use crate::log::Index;
use crate::raft_log::snapshot::{SnapshotId, header_without_crc};

fn keyring() -> OpenKeyring {
    let tenant = felix_keys::HybridPrivateKey::generate().expect("tenant key");
    Keyring::create(b"t", tenant.public_key(), 0)
        .expect("keyring")
        .1
}

fn header(index: u64, meta: usize, data: usize) -> [u8; HEADER_LEN] {
    let last = Some(SnapshotId {
        term: 3,
        index: Index::new(index),
    });
    header_without_crc(last, meta, data as u64).expect("header")
}

fn body(len: usize, seed: u8) -> Vec<u8> {
    (0..len)
        .map(|i| (i as u8).wrapping_mul(31) ^ seed)
        .collect()
}

#[test]
fn bodies_of_every_size_open_to_what_was_sealed() {
    let keys = keyring();
    for data_len in [
        0,
        1,
        CHUNK_LEN - 9,
        CHUNK_LEN - 8,
        CHUNK_LEN,
        3 * CHUNK_LEN + 5,
    ] {
        let meta = body(8, 1);
        let data = body(data_len, 2);
        let header = header(7, meta.len(), data.len());
        let sealed = seal(&keys, &header, &[&meta, &data]).expect("seal");
        assert_eq!(
            Some(sealed.len() as u64),
            file_len((meta.len() + data.len()) as u64),
            "{data_len}"
        );
        let opened = open(Some(&keys), &sealed, "test").expect("open");
        let mut want = header.to_vec();
        want.extend_from_slice(&meta);
        want.extend_from_slice(&data);
        assert_eq!(opened, want, "{data_len}");
    }
}

#[test]
fn an_empty_snapshot_still_has_one_chunk() {
    let keys = keyring();
    let header = header(1, 0, 0);
    let sealed = seal(&keys, &header, &[]).expect("seal");
    assert_eq!(sealed.len(), SEAL_HEADER_LEN + HEADER_LEN + TAG_LEN);
    assert_eq!(open(Some(&keys), &sealed, "test").expect("open"), header);
}

#[test]
fn the_plaintext_is_not_in_the_file() {
    let keys = keyring();
    let data = b"consumer-group-offsets".repeat(4000);
    let header = header(1, 0, data.len());
    let sealed = seal(&keys, &header, &[&data]).expect("seal");
    assert!(is_sealed(&sealed));
    assert!(!sealed.windows(22).any(|w| w == b"consumer-group-offsets"));
}

#[test]
fn a_cut_reordered_or_changed_file_does_not_open() {
    let keys = keyring();
    let data = body(3 * CHUNK_LEN, 5);
    let header = header(9, 0, data.len());
    let sealed = seal(&keys, &header, &[&data]).expect("seal");
    let start = SEAL_HEADER_LEN + HEADER_LEN;
    let chunk = CHUNK_LEN + TAG_LEN;

    // Cut after a whole chunk: shorter than the header declares.
    assert!(open(Some(&keys), &sealed[..start + 2 * chunk], "test").is_err());

    // Two chunks swapped.
    let mut swapped = sealed.clone();
    swapped[start..start + chunk].copy_from_slice(&sealed[start + chunk..start + 2 * chunk]);
    swapped[start + chunk..start + 2 * chunk].copy_from_slice(&sealed[start..start + chunk]);
    assert!(open(Some(&keys), &swapped, "test").is_err());

    // A byte of a chunk changed.
    let mut flipped = sealed.clone();
    flipped[start + chunk + 10] ^= 1;
    assert!(open(Some(&keys), &flipped, "test").is_err());

    // The snapshot header says another index: the chunks are bound to it.
    let mut moved = sealed.clone();
    moved[SEAL_HEADER_LEN + 15] ^= 1;
    assert!(open(Some(&keys), &moved, "test").is_err());

    // The crc is not bound: a receive writes it last. Changing it alone
    // still opens, and the decode after the open then refuses it.
    let mut crc = sealed.clone();
    crc[SEAL_HEADER_LEN + 37] ^= 1;
    assert!(open(Some(&keys), &crc, "test").is_ok());
}

#[test]
fn a_snapshot_cut_to_fewer_chunks_with_a_matching_header_does_not_open() {
    // A file whose header is changed to declare fewer chunks fails: the
    // header is bound, and so is which chunk is the last.
    let keys = keyring();
    let data = body(2 * CHUNK_LEN, 6);
    let sealed = seal(&keys, &header(4, 0, data.len()), &[&data]).expect("seal");
    let start = SEAL_HEADER_LEN + HEADER_LEN;
    let mut cut = sealed[..start + CHUNK_LEN + TAG_LEN].to_vec();
    cut[SEAL_HEADER_LEN..start].copy_from_slice(&header(4, 0, CHUNK_LEN));
    assert!(open(Some(&keys), &cut, "test").is_err());
}

#[test]
fn a_sealed_file_does_not_open_without_its_keyring() {
    let keys = keyring();
    let data = body(100, 7);
    let sealed = seal(&keys, &header(2, 0, data.len()), &[&data]).expect("seal");
    assert!(open(None, &sealed, "test").is_err());
    assert!(open(Some(&keyring()), &sealed, "test").is_err());
}

#[test]
fn a_sealer_fed_in_pieces_writes_what_one_seal_does_and_refuses_too_much() {
    let keys = keyring();
    let meta = body(5, 8);
    let data = body(2 * CHUNK_LEN + 3, 9);
    let header = header(6, meta.len(), data.len());
    let mut sealer = Sealer::new(&keys, &header).expect("sealer");
    let mut out = sealer.seal_header().to_vec();
    out.extend_from_slice(&header);
    sealer.push(&meta, &mut out).expect("meta");
    for piece in data.chunks(1000) {
        sealer.push(piece, &mut out).expect("piece");
    }
    assert!(sealer.push(b"x", &mut Vec::new()).is_err());
    sealer.finish(&mut out).expect("finish");
    let opened = open(Some(&keys), &out, "test").expect("open");
    assert_eq!(&opened[HEADER_LEN..HEADER_LEN + 5], &meta[..]);
    assert_eq!(&opened[HEADER_LEN + 5..], &data[..]);

    let mut short = Sealer::new(&keys, &header).expect("sealer");
    short.push(&meta, &mut Vec::new()).expect("meta");
    assert!(short.finish(&mut Vec::new()).is_err());
}

#[test]
fn a_body_reader_streams_the_plaintext_and_checks_the_last_chunk() {
    let keys = keyring();
    let dir = tempfile::tempdir().expect("dir");
    for data_len in [0, CHUNK_LEN, CHUNK_LEN + 1] {
        let meta = body(3, 1);
        let data = body(data_len, 2);
        let header = header(5, meta.len(), data.len());
        let sealed = seal(&keys, &header, &[&meta, &data]).expect("seal");
        let path = dir.path().join("snap");
        std::fs::write(&path, &sealed).expect("write");
        let mut file = crate::fs::File::open(&path).expect("open");
        let mut skip = vec![0u8; SEAL_HEADER_LEN + HEADER_LEN];
        file.read_exact(&mut skip).expect("headers");
        let seal_header: [u8; SEAL_HEADER_LEN] = skip[..SEAL_HEADER_LEN].try_into().unwrap();
        let opener = Opener::new(Some(&keys), &seal_header, &header, "test").expect("opener");
        let mut reader = Body::new(file, Some(opener));
        assert_eq!(reader.read(3).expect("meta"), meta);
        let mut got = Vec::new();
        while got.len() < data_len {
            got.extend(reader.read(700.min(data_len - got.len())).expect("data"));
        }
        assert_eq!(got, data, "{data_len}");
        reader.finish().expect("finish");
    }
}

/// A damaged header can declare lengths whose sum, or whose sealed file
/// length, is past `u64`; reading one fails instead of overflowing.
#[test]
fn a_header_declaring_a_length_past_any_file_is_refused() {
    let keys = keyring();
    let sealed = seal(&keys, &header(7, 8, 8), &[&body(8, 1), &body(8, 2)]).expect("seal");
    for (meta, data) in [
        (u32::MAX, u64::MAX),
        (0, u64::MAX),
        (0, u64::MAX - 100),
        (1, u64::MAX - (u64::MAX / CHUNK_LEN as u64)),
    ] {
        let mut damaged = sealed.clone();
        let at = SEAL_HEADER_LEN;
        damaged[at + 24..at + 28].copy_from_slice(&meta.to_be_bytes());
        damaged[at + 28..at + 36].copy_from_slice(&data.to_be_bytes());
        let err = open(Some(&keys), &damaged, "test").expect_err("past any file");
        assert_eq!(err.kind(), io::ErrorKind::InvalidData, "{meta} {data}");
        let seal_header: &[u8; SEAL_HEADER_LEN] = damaged[..at].try_into().expect("seal header");
        let header: &[u8; HEADER_LEN] = damaged[at..at + HEADER_LEN].try_into().expect("header");
        assert!(Opener::new(Some(&keys), seal_header, header, "test").is_err());
    }
    // The fuzz target's crash: a seal header followed by one declaring
    // `u32` plus `u64::MAX` bytes.
    let found = [
        70, 88, 83, 78, 184, 179, 83, 83, 0, 1, 0, 0, 0, 0, 88, 179, 83, 83, 0, 1, 0, 0, 0, 0, 88,
        0, 0, 0, 200, 37, 0, 0, 0, 255, 255, 255, 255, 255, 255, 255, 255, 255, 0, 0, 0, 0, 0, 200,
        37, 0, 0, 0, 255, 255, 255, 255, 255, 255, 255, 255, 255, 0, 0, 0, 0, 0, 0,
    ];
    assert!(open(Some(&keys), &found, "test").is_err());
}
