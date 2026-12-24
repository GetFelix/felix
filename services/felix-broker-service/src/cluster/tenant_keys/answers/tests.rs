use felix_keys::{KeyCustody, KeyError, KeyId, LocalCustody, RootSet, SecretKey};
use felix_storage::encryption::{
    KeyringError, KeyringSource, TenantKeys, TenantStatus, Wait, WrapKey,
};

use super::super::tests::{
    CLUSTER, answer, answer_at, answer_retiring, answers, copy_kids, older_keyring, parsed,
    rewrapped, root_of, sealed, snapshot, started, store, store_under, tenant,
};
use super::*;

/// Makes every write of the copy in `dir` fail until dropped: the write goes
/// through a temporary file, and a directory has its name.
struct Unwritable(PathBuf);

impl Unwritable {
    fn new(dir: &Path) -> Self {
        let temporary = dir.join(FILE_NAME).with_extension("tmp");
        std::fs::create_dir(&temporary).unwrap();
        Self(temporary)
    }
}

impl Drop for Unwritable {
    fn drop(&mut self) {
        std::fs::remove_dir(&self.0).unwrap();
    }
}

fn kids(keys: &[&Sealed]) -> Vec<String> {
    let mut kids: Vec<String> = keys.iter().map(|key| key.kid.clone()).collect();
    kids.sort();
    kids
}

fn current_kid(store: &TenantKeyStore, tenant: &str) -> String {
    store.current(tenant).unwrap().public_key().id().to_string()
}

/// The answer for one tenant, fetched because a shard opened while it was
/// unknown, does not drop a version the copy holds.
#[tokio::test]
async fn a_single_tenant_answer_keeps_the_copys_other_versions() {
    let dir = tempfile::tempdir().unwrap();
    let root = LocalCustody::generate().unwrap();
    let (x, _) = sealed(&root, CLUSTER, "t1");
    let (y, _) = sealed(&root, CLUSTER, "t1");
    write(dir.path(), &snapshot(vec![("t1", tenant(&[&x, &y], &y))])).unwrap();
    let store = store(root);
    let mut answers = answers(&store, dir.path());
    let _ = store.status("t1");
    assert_eq!(answers.due(), ["t1"]);
    let ask = answers.ask("t1");
    answers
        .take_one(ask, Ok(Some(tenant(&[&x], &x))))
        .await
        .unwrap();
    let kept = read(dir.path()).unwrap().unwrap();
    assert_eq!(kept.tenants["t1"].keys.len(), 2);
    assert_eq!(
        kept.tenants["t1"].current, x.kid,
        "the answer's current wins"
    );
}

/// A copy that cannot be written while one tenant's answer is taken loses
/// nothing: the next whole answer still merges with what the copy held.
#[tokio::test]
async fn a_failed_write_of_one_tenants_answer_loses_no_version_from_the_copy() {
    let dir = tempfile::tempdir().unwrap();
    let root = LocalCustody::generate().unwrap();
    let (x, _) = sealed(&root, CLUSTER, "t1");
    let (y, _) = sealed(&root, CLUSTER, "t1");
    let (z, _) = sealed(&root, CLUSTER, "t2");
    write(dir.path(), &snapshot(vec![("t1", tenant(&[&x, &y], &y))])).unwrap();
    let store = store(root);
    let mut answers = answers(&store, dir.path());
    answers.start_from_copy().await.unwrap();

    let unwritable = Unwritable::new(dir.path());
    let ask = answers.ask("t2");
    answers
        .take_one(ask, Ok(Some(tenant(&[&z], &z))))
        .await
        .unwrap_err();
    drop(unwritable);

    // A restored control plane lists t1 without Y.
    let restored = answer(&snapshot(vec![
        ("t1", tenant(&[&x], &x)),
        ("t2", tenant(&[&z], &z)),
    ]));
    answers.take(parsed(&restored)).await.unwrap();
    assert_eq!(
        copy_kids(dir.path(), "t1"),
        kids(&[&x, &y]),
        "the copy lost a version its shards may be wrapped to"
    );
}

/// A version of an answer whose write failed is held from then on, and
/// reaches the copy later even when no later answer lists it.
#[tokio::test]
async fn a_version_whose_write_failed_reaches_the_copy_though_no_longer_listed() {
    for one in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let root = LocalCustody::generate().unwrap();
        let (x, _) = sealed(&root, CLUSTER, "t1");
        let (y, y_id) = sealed(&root, CLUSTER, "t1");
        let before = answer(&snapshot(vec![("t1", tenant(&[&x], &x))]));
        let store = store(root);
        let mut answers = started(&store, dir.path(), before.clone()).await;

        let unwritable = Unwritable::new(dir.path());
        let rotated = tenant(&[&x, &y], &y);
        if one {
            let ask = answers.ask("t1");
            answers.take_one(ask, Ok(Some(rotated))).await.unwrap_err();
        } else {
            let rotated = answer(&snapshot(vec![("t1", rotated)]));
            answers.take(parsed(&rotated)).await.unwrap_err();
        }
        assert_eq!(current_kid(&store, "t1"), x.kid, "Y is not in use");
        assert!(store.by_id("t1", y_id).is_some());
        assert_eq!(copy_kids(dir.path(), "t1"), kids(&[&x]));
        drop(unwritable);

        // The control plane is restored from before the rotation.
        answers.take(parsed(&before)).await.unwrap();
        assert_eq!(copy_kids(dir.path(), "t1"), kids(&[&x, &y]), "one: {one}");
        assert_eq!(current_kid(&store, "t1"), x.kid);
        assert!(matches!(older_keyring(&store, "t1"), WrapKey::This(_)));
    }
}

/// A new key is not used, and `seq` does not move, until a write of the copy
/// lands. The next answer writes again though it is the same.
#[tokio::test]
async fn a_new_key_waits_for_the_write_and_an_unchanged_answer_writes_again() {
    let dir = tempfile::tempdir().unwrap();
    let root = LocalCustody::generate().unwrap();
    let (x, _) = sealed(&root, CLUSTER, "t1");
    let (y, _) = sealed(&root, CLUSTER, "t1");
    let store = store(root);
    let first = answer_at(&snapshot(vec![("t1", tenant(&[&x], &x))]), 1);
    let mut answers = started(&store, dir.path(), first).await;
    assert!(matches!(older_keyring(&store, "t1"), WrapKey::This(_)));

    let rotated = answer_at(&snapshot(vec![("t1", tenant(&[&x, &y], &y))]), 2);
    let unwritable = Unwritable::new(dir.path());
    for _ in 0..2 {
        answers.take(parsed(&rotated)).await.unwrap_err();
        assert_eq!(current_kid(&store, "t1"), x.kid);
        assert_eq!(store.applied_view(), (Some(1), Vec::new()));
    }
    drop(unwritable);
    answers.take(parsed(&rotated)).await.unwrap();
    assert_eq!(copy_kids(dir.path(), "t1"), kids(&[&x, &y]));
    assert_eq!(current_kid(&store, "t1"), y.kid);
    assert_eq!(store.applied_view(), (Some(2), Vec::new()));
}

/// A listed key that does not open is an error, and the copy takes the entry
/// all the same: the next start checks it again and refuses.
#[tokio::test]
async fn the_copy_keeps_a_listed_key_that_does_not_open() {
    let dir = tempfile::tempdir().unwrap();
    let root = LocalCustody::generate().unwrap();
    let other_root = LocalCustody::generate().unwrap();
    let (x, _) = sealed(&root, CLUSTER, "t1");
    let (bad, _) = sealed(&other_root, CLUSTER, "t1");
    let store = store(root);
    let first = answer(&snapshot(vec![("t1", tenant(&[&x], &x))]));
    let mut answers = started(&store, dir.path(), first).await;
    let next = answer(&snapshot(vec![("t1", tenant(&[&x, &bad], &bad))]));
    answers.take(parsed(&next)).await.unwrap_err();
    assert_eq!(
        current_kid(&store, "t1"),
        x.kid,
        "the tenant keeps what it had"
    );
    assert_eq!(copy_kids(dir.path(), "t1"), kids(&[&x, &bad]));
    let err = Answers::open(Arc::clone(&store), dir.path().to_owned())
        .unwrap()
        .start_from_copy()
        .await
        .unwrap_err();
    assert!(format!("{err:#}").contains("do not open"), "{err:#}");
}

/// One tenant's key that does not open is not kept, and the tenant is not
/// asked about again until the pause is over or a tenant is deleted.
#[tokio::test]
async fn one_tenants_key_that_does_not_open_is_not_kept_and_waits() {
    let dir = tempfile::tempdir().unwrap();
    let (bad, _) = sealed(&LocalCustody::generate().unwrap(), CLUSTER, "t1");
    let store = store(LocalCustody::generate().unwrap());
    let mut answers = started(&store, dir.path(), answer(&snapshot(vec![]))).await;
    assert!(matches!(store.status("t1"), TenantStatus::Unknown));
    assert_eq!(answers.due(), ["t1"]);
    let ask = answers.ask("t1");
    answers
        .take_one(ask, Ok(Some(tenant(&[&bad], &bad))))
        .await
        .unwrap_err();
    assert_eq!(read(dir.path()).unwrap(), Some(snapshot(vec![])));

    assert!(matches!(store.status("t1"), TenantStatus::Unknown));
    assert!(answers.due().is_empty(), "asked again within the pause");
    store.forget_tenant("t1");
    assert!(matches!(store.status("t1"), TenantStatus::Unknown));
    assert_eq!(
        answers.due(),
        ["t1"],
        "a deletion does not wait out old failures"
    );
}

/// A fetch that fails leaves the tenant unknown and waiting.
#[tokio::test]
async fn a_failed_fetch_of_one_tenant_leaves_it_unknown_and_waits() {
    let dir = tempfile::tempdir().unwrap();
    let store = store(LocalCustody::generate().unwrap());
    let mut answers = started(&store, dir.path(), answer(&snapshot(vec![]))).await;
    let _ = store.status("t1");
    assert_eq!(answers.due(), ["t1"]);
    let ask = answers.ask("t1");
    let err = answers
        .take_one(ask, Err(anyhow::anyhow!("down")))
        .await
        .unwrap_err();
    assert_eq!(format!("{err:#}"), "tenant t1: down");
    assert!(matches!(store.status("t1"), TenantStatus::Unknown));
    assert!(answers.due().is_empty());
}

/// A "no key" answer to a question asked before a tenant was deleted is
/// about the old tenant, so it does not make the new one plaintext.
#[tokio::test]
async fn a_no_key_answer_from_before_a_deletion_is_discarded() {
    let dir = tempfile::tempdir().unwrap();
    let store = store(LocalCustody::generate().unwrap());
    let mut answers = started(&store, dir.path(), answer(&snapshot(vec![]))).await;
    let ask = answers.ask("t1");
    store.forget_tenant("t1");
    answers.take_one(ask, Ok(None)).await.unwrap();
    assert!(matches!(store.status("t1"), TenantStatus::Unknown));
    let ask = answers.ask("t1");
    answers.take_one(ask, Ok(None)).await.unwrap();
    assert!(matches!(store.status("t1"), TenantStatus::Plaintext));
}

/// One tenant's answer moves no `seq` and retires nothing. It says nothing
/// of how fresh the other tenants' keys are.
#[tokio::test]
async fn one_tenants_answer_moves_no_seq_and_retires_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let root = LocalCustody::generate().unwrap();
    let (x, _) = sealed(&root, CLUSTER, "t1");
    let (y, _) = sealed(&root, CLUSTER, "t1");
    let store = store(root);
    let first = answer_at(&snapshot(vec![("t1", tenant(&[&x, &y], &y))]), 4);
    let mut answers = started(&store, dir.path(), first).await;
    let mut keys = tenant(&[&y], &y);
    keys.retired = vec![RetiredKid { kid: x.kid.clone() }];
    let ask = answers.ask("t1");
    answers.take_one(ask, Ok(Some(keys))).await.unwrap();
    assert_eq!(store.applied_view(), (Some(4), Vec::new()));
    assert!(store.retired_seen().is_empty());
    let copy = std::fs::read_to_string(dir.path().join(FILE_NAME)).unwrap();
    assert!(
        !copy.contains("retired"),
        "a tombstone is never kept: {copy}"
    );
}

/// A retired version is noted only once the answer naming it is written, so
/// no census drops a version while the copy lags.
#[tokio::test]
async fn a_retire_is_noted_only_once_the_copy_is_written() {
    let dir = tempfile::tempdir().unwrap();
    let root = LocalCustody::generate().unwrap();
    let (x, _) = sealed(&root, CLUSTER, "t1");
    let (y, _) = sealed(&root, CLUSTER, "t1");
    let (z, _) = sealed(&root, CLUSTER, "t1");
    let store = store(root);
    let first = answer_at(&snapshot(vec![("t1", tenant(&[&x, &y], &y))]), 1);
    let mut answers = started(&store, dir.path(), first).await;
    let next = answer_retiring(
        &snapshot(vec![("t1", tenant(&[&y, &z], &z))]),
        3,
        "t1",
        &[&x],
    );
    let unwritable = Unwritable::new(dir.path());
    answers.take(parsed(&next)).await.unwrap_err();
    assert!(store.retired_seen().is_empty());
    drop(unwritable);
    answers.take(parsed(&next)).await.unwrap();
    assert_eq!(
        store.retired_seen(),
        Retired::from([("t1".to_owned(), x.kid.clone())])
    );
    assert_eq!(copy_kids(dir.path(), "t1"), kids(&[&x, &y, &z]));
}

/// A retire named by an answer that changes nothing in the copy is noted: a
/// broker that started from a copy taken after an earlier such answer would
/// otherwise never drop the version.
#[tokio::test]
async fn an_unchanged_answer_notes_what_it_names_retired() {
    let dir = tempfile::tempdir().unwrap();
    let root = LocalCustody::generate().unwrap();
    let (x, _) = sealed(&root, CLUSTER, "t1");
    let (y, _) = sealed(&root, CLUSTER, "t1");
    // The order an answer that leaves X out gives the copy.
    let copy = snapshot(vec![("t1", tenant(&[&y, &x], &y))]);
    write(dir.path(), &copy).unwrap();
    let store = store(root);
    let mut answers = answers(&store, dir.path());
    answers.start_from_copy().await.unwrap();
    let next = answer_retiring(&snapshot(vec![("t1", tenant(&[&y], &y))]), 3, "t1", &[&x]);
    let _unwritable = Unwritable::new(dir.path());
    answers.take(parsed(&next)).await.unwrap();
    assert_eq!(
        store.retired_seen(),
        Retired::from([("t1".to_owned(), x.kid.clone())])
    );
    assert_eq!(read(dir.path()).unwrap(), Some(copy));
}

/// A root key that calls `opening` each time it opens a tenant key.
struct Watched {
    root: LocalCustody,
    opening: Box<dyn Fn() + Send + Sync>,
}

impl KeyCustody for Watched {
    fn root_id(&self) -> KeyId {
        self.root.root_id()
    }

    fn wrap(&self, key: &SecretKey, context: &[u8]) -> Result<Vec<u8>, KeyError> {
        self.root.wrap(key, context)
    }

    fn unwrap(&self, wrapped: &[u8], context: &[u8]) -> Result<SecretKey, KeyError> {
        (self.opening)();
        self.root.unwrap(wrapped, context)
    }
}

/// A version listed again is no longer retired by the time any key of that
/// answer opens, which can take long: a census that finishes then would drop
/// a version the answer has just put back.
#[tokio::test]
async fn a_version_listed_again_is_not_retired_while_the_answer_applies() {
    use std::sync::OnceLock;
    use std::sync::atomic::{AtomicUsize, Ordering};
    let dir = tempfile::tempdir().unwrap();
    let root = LocalCustody::generate().unwrap();
    let (x, _) = sealed(&root, CLUSTER, "t1");
    let (y, _) = sealed(&root, CLUSTER, "t1");
    let (z, _) = sealed(&root, CLUSTER, "t1");
    let watched: Arc<OnceLock<Arc<TenantKeyStore>>> = Arc::default();
    let retired_at_open = Arc::new(AtomicUsize::new(usize::MAX));
    let store = store_under(Arc::new(Watched {
        root,
        opening: {
            let (watched, seen) = (Arc::clone(&watched), Arc::clone(&retired_at_open));
            Box::new(move || {
                if let Some(store) = watched.get() {
                    seen.store(store.retired_seen().len(), Ordering::SeqCst);
                }
            })
        },
    }));
    write(dir.path(), &snapshot(vec![("t1", tenant(&[&x, &y], &y))])).unwrap();
    let first = answer_retiring(&snapshot(vec![("t1", tenant(&[&y], &y))]), 3, "t1", &[&x]);
    let mut answers = started(&store, dir.path(), first).await;
    assert_eq!(store.retired_seen().len(), 1);
    assert!(watched.set(Arc::clone(&store)).is_ok());

    let again = answer_at(&snapshot(vec![("t1", tenant(&[&x, &y, &z], &z))]), 4);
    answers.take(parsed(&again)).await.unwrap();
    assert_eq!(retired_at_open.load(Ordering::SeqCst), 0);
}

/// The copy taken at a start is not an answer: its tenants get no new
/// keyring until an answer applies, even one that changes nothing.
#[tokio::test]
async fn the_copy_is_not_an_answer_and_an_unchanged_one_is() {
    let dir = tempfile::tempdir().unwrap();
    let root = LocalCustody::generate().unwrap();
    let (x, _) = sealed(&root, CLUSTER, "t1");
    let keys = snapshot(vec![("t1", tenant(&[&x], &x))]);
    write(dir.path(), &keys).unwrap();
    let store = store(root);
    let mut answers = answers(&store, dir.path());
    assert!(answers.has_copy());
    answers.start_from_copy().await.unwrap();
    assert_eq!(current_kid(&store, "t1"), x.kid);
    assert!(matches!(
        older_keyring(&store, "t1"),
        WrapKey::NotYet(Wait::Answer)
    ));
    assert_eq!(store.applied_view(), (None, Vec::new()));

    answers.take(parsed(&answer_at(&keys, 7))).await.unwrap();
    assert!(matches!(older_keyring(&store, "t1"), WrapKey::This(_)));
    assert_eq!(store.applied_view(), (Some(7), Vec::new()));
}

/// A start that is refused may be tried again with only the earlier root, so
/// it moves no kept key to the new one.
#[tokio::test]
async fn a_refused_start_leaves_kept_keys_under_the_earlier_root() {
    let dir = tempfile::tempdir().unwrap();
    let old = Arc::new(LocalCustody::generate().unwrap());
    let new = Arc::new(LocalCustody::generate().unwrap());
    let (kept, _) = sealed(&old, CLUSTER, "gone");
    let (x, _) = sealed(&old, CLUSTER, "t1");
    let (bad, _) = sealed(&LocalCustody::generate().unwrap(), CLUSTER, "t2");
    write(
        dir.path(),
        &snapshot(vec![("gone", tenant(&[&kept], &kept))]),
    )
    .unwrap();
    let both: Arc<dyn KeyCustody> = Arc::new(RootSet::new(
        new.clone(),
        vec![old.clone() as Arc<dyn KeyCustody>],
    ));
    let root_in_copy = || root_of(&read(dir.path()).unwrap().unwrap().tenants["gone"].keys[0]);

    let listed = answer(&snapshot(vec![
        ("t1", tenant(&[&x], &x)),
        ("t2", tenant(&[&bad], &bad)),
    ]));
    let store = store_under(Arc::clone(&both));
    answers(&store, dir.path())
        .start(parsed(&listed))
        .await
        .unwrap_err();
    assert_eq!(root_in_copy(), old.root_id());

    // t2 is fixed, and the start that goes on moves it.
    let (t2, _) = sealed(&old, CLUSTER, "t2");
    let t2 = rewrapped(&t2, &old, &new, "t2");
    let listed = answer(&snapshot(vec![
        ("t1", tenant(&[&x], &x)),
        ("t2", tenant(&[&t2], &t2)),
    ]));
    started(&store_under(both), dir.path(), listed).await;
    assert_eq!(root_in_copy(), new.root_id());
}

/// A start whose answer cannot be kept is refused: the next one, with the
/// control plane down, would lack keys this one's shards are wrapped to.
#[tokio::test]
async fn a_start_that_cannot_write_the_copy_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let root = LocalCustody::generate().unwrap();
    let (x, _) = sealed(&root, CLUSTER, "t1");
    let store = store(root);
    let _unwritable = Unwritable::new(dir.path());
    answers(&store, dir.path())
        .start(parsed(&answer(&snapshot(vec![("t1", tenant(&[&x], &x))]))))
        .await
        .unwrap_err();
    assert_eq!(read(dir.path()).unwrap(), None);
}

/// A copy that does not read is not taken for none: writing over it would
/// lose the versions only it holds.
#[test]
fn a_damaged_copy_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join(FILE_NAME), b"not json").unwrap();
    let store = store(LocalCustody::generate().unwrap());
    assert!(Answers::open(store, dir.path().to_owned()).is_err());
}

/// A rotation lands in the middle of a pass at rest and its copy cannot be
/// written: the keyrings the pass has not reached stay on a key the copy
/// holds (#4067).
#[tokio::test(flavor = "multi_thread")]
async fn a_rotation_during_a_pass_at_rest_moves_nothing_to_an_unwritten_key() {
    use felix_storage::encryption::Keyring;
    let dir = tempfile::tempdir().unwrap();
    let root = LocalCustody::generate().unwrap();
    let (x, _) = sealed(&root, CLUSTER, "t1");
    let (y, _) = sealed(&root, CLUSTER, "t1");
    let (z, _) = sealed(&root, CLUSTER, "t1");
    let store = store(root);
    let first = answer(&snapshot(vec![("t1", tenant(&[&x], &x))]));
    let mut answers = started(&store, dir.path(), first).await;
    let shards = Arc::new(KeyringSource::new(CLUSTER, Arc::clone(&store) as _));
    store.rewrap(Arc::clone(&shards));
    let closed = [dir.path().join("a"), dir.path().join("b")];
    for shard in &closed {
        drop(shards.open(shard, "t1").unwrap().unwrap());
    }
    let next = answer(&snapshot(vec![("t1", tenant(&[&x, &y], &y))]));
    answers.take(parsed(&next)).await.unwrap();

    // The pass asks whether to stop before each keyring: rotate again before
    // the second, with the copy unwritable.
    let unwritable = Unwritable::new(dir.path());
    let rotated = answer(&snapshot(vec![("t1", tenant(&[&x, &y, &z], &z))]));
    let runtime = tokio::runtime::Handle::current();
    let calls = std::cell::Cell::new(0);
    let answers = std::cell::RefCell::new(answers);
    tokio::task::block_in_place(|| {
        store.rewrap_at_rest(&[dir.path().to_path_buf()], &|| {
            calls.set(calls.get() + 1);
            if calls.get() == 2 {
                runtime
                    .block_on(answers.borrow_mut().take(parsed(&rotated)))
                    .unwrap_err();
            }
            false
        });
    });
    drop(unwritable);
    assert_eq!(current_kid(&store, "t1"), y.kid);
    let copy = copy_kids(dir.path(), "t1");
    for shard in &closed {
        let on = Keyring::load(shard)
            .unwrap()
            .unwrap()
            .tenant_key()
            .to_string();
        assert!(copy.contains(&on), "a keyring is on a key the copy lacks");
    }
}

/// Every reason a keyring gets no key, and that only a refused new keyring
/// makes the broker ask the control plane.
#[tokio::test]
async fn each_reason_for_no_key_is_told_apart() {
    let dir = tempfile::tempdir().unwrap();
    let root = LocalCustody::generate().unwrap();
    let (x, x_id) = sealed(&root, CLUSTER, "t1");
    let keys = snapshot(vec![("t1", tenant(&[&x], &x))]);
    write(dir.path(), &keys).unwrap();
    let store = Arc::new(TenantKeyStore::new(Arc::new(root), CLUSTER));
    let mut answers = answers(&store, dir.path());
    answers.start_from_copy().await.unwrap();

    let finalized = Arc::new(std::sync::atomic::AtomicBool::new(false));
    assert!(matches!(
        store.wrap_key("t1", None),
        WrapKey::NotYet(Wait::Status)
    ));
    let may = Arc::clone(&finalized);
    store.seal_when(move || may.load(std::sync::atomic::Ordering::SeqCst));
    assert!(matches!(store.wrap_key("t1", None), WrapKey::Never));
    finalized.store(true, std::sync::atomic::Ordering::SeqCst);

    assert!(matches!(store.wrap_key("t1", Some(x_id)), WrapKey::Already));
    assert!(matches!(
        older_keyring(&store, "new"),
        WrapKey::NotYet(Wait::Status)
    ));
    assert_eq!(answers.due(), Vec::<String>::new(), "only an open asks");
    assert!(matches!(
        store.wrap_key("t1", None),
        WrapKey::NotYet(Wait::Answer)
    ));
    assert_eq!(answers.due(), ["t1"]);
    assert!(matches!(
        store.wrap_key("new", None),
        WrapKey::NotYet(Wait::Status)
    ));
    assert_eq!(answers.due(), ["new"], "t1 was just asked about");

    answers.take(parsed(&answer(&keys))).await.unwrap();
    assert!(matches!(store.wrap_key("t1", None), WrapKey::This(_)));
    let ask = answers.ask("new");
    answers.take_one(ask, Ok(None)).await.unwrap();
    assert!(matches!(store.wrap_key("new", None), WrapKey::Never));
}

/// The keyring of the shard in `dir`, opened or made with `store`'s keys.
fn open_shard(store: &Arc<TenantKeyStore>, dir: &Path) -> Result<KeyId, KeyringError> {
    KeyringSource::new(CLUSTER, Arc::clone(store) as _)
        .open(dir, "t1")
        .map(|keys| keys.expect("never in the clear").wrapped_to().unwrap())
}

/// A shard made after an answer whose copy never reached the disk opens
/// again after a restart, with the control plane down and with one restored
/// from before the new key: nothing was made under it. The broker crashed
/// before the write, or the write failed (#4067).
#[tokio::test]
async fn a_shard_made_before_the_copy_is_written_opens_after_a_restart() {
    for crash in [false, true] {
        for restored in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let root = LocalCustody::generate().unwrap();
            let root_bytes = root.file_bytes().unwrap();
            let (x, x_id) = sealed(&root, CLUSTER, "t1");
            let (y, _) = sealed(&root, CLUSTER, "t1");
            let before = answer(&snapshot(vec![("t1", tenant(&[&x], &x))]));
            let running = store(root);
            let mut taking = started(&running, dir.path(), before.clone()).await;
            let rotated = snapshot(vec![("t1", tenant(&[&x, &y], &y))]);
            if crash {
                let (_, errors) = taking.open_keys(rotated, Kept::default()).await.unwrap();
                assert!(errors.is_empty());
            } else {
                let _unwritable = Unwritable::new(dir.path());
                taking.take(parsed(&answer(&rotated))).await.unwrap_err();
            }
            let shard = dir.path().join("shard");
            assert_eq!(open_shard(&running, &shard).unwrap(), x_id);
            drop((taking, running));

            let root = LocalCustody::from_file_bytes(&root_bytes).unwrap();
            let again = store_under(Arc::new(root));
            let mut starting = answers(&again, dir.path());
            if restored {
                starting.start(parsed(&before)).await.unwrap();
            } else {
                starting.start_from_copy().await.unwrap();
            }
            assert_eq!(open_shard(&again, &shard).unwrap(), x_id, "crash: {crash}");
        }
    }
}

/// A keyring already on a key opens as soon as the key does, before the copy
/// is written.
#[tokio::test]
async fn a_keyring_on_a_new_key_opens_before_the_copy_is_written() {
    let dir = tempfile::tempdir().unwrap();
    let elsewhere = tempfile::tempdir().unwrap();
    let root = LocalCustody::generate().unwrap();
    let root_bytes = root.file_bytes().unwrap();
    let (x, _) = sealed(&root, CLUSTER, "t1");
    let (y, y_id) = sealed(&root, CLUSTER, "t1");
    let rotated = answer(&snapshot(vec![("t1", tenant(&[&x, &y], &y))]));
    let shard = dir.path().join("shard");
    {
        let root = LocalCustody::from_file_bytes(&root_bytes).unwrap();
        let other = store_under(Arc::new(root));
        started(&other, elsewhere.path(), rotated.clone()).await;
        assert_eq!(open_shard(&other, &shard).unwrap(), y_id);
    }

    write(dir.path(), &snapshot(vec![("t1", tenant(&[&x], &x))])).unwrap();
    let store = store(root);
    let mut answers = answers(&store, dir.path());
    answers.start_from_copy().await.unwrap();
    assert!(matches!(
        open_shard(&store, &shard),
        Err(KeyringError::MissingTenantKey(id)) if id == y_id
    ));
    let _unwritable = Unwritable::new(dir.path());
    answers.take(parsed(&rotated)).await.unwrap_err();
    assert_eq!(open_shard(&store, &shard).unwrap(), y_id);
}

/// A plaintext tenant gets its first key and the copy cannot be written: its
/// new shards are refused, and not opened in the clear, until it is.
#[tokio::test]
async fn a_tenants_first_key_ends_plaintext_before_the_copy_is_written() {
    for one in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let root = LocalCustody::generate().unwrap();
        let (x, x_id) = sealed(&root, CLUSTER, "t1");
        let store = store(root);
        let mut answers = started(&store, dir.path(), answer(&snapshot(vec![]))).await;
        let ask = answers.ask("t1");
        answers.take_one(ask, Ok(None)).await.unwrap();
        assert_eq!(store.status("t1"), TenantStatus::Plaintext);

        let unwritable = Unwritable::new(dir.path());
        let keyed = tenant(&[&x], &x);
        let whole = answer(&snapshot(vec![("t1", keyed.clone())]));
        if one {
            let ask = answers.ask("t1");
            answers.take_one(ask, Ok(Some(keyed))).await.unwrap_err();
        } else {
            answers.take(parsed(&whole)).await.unwrap_err();
        }
        let shard = dir.path().join("shard");
        assert_eq!(store.status("t1"), TenantStatus::Unknown);
        assert!(matches!(
            open_shard(&store, &shard),
            Err(KeyringError::UnknownTenantKey(_))
        ));
        assert!(!shard.exists());
        // The refused open asks about the tenant, which waits after a
        // failure of its own.
        let due: &[&str] = if one { &[] } else { &["t1"] };
        assert_eq!(answers.due(), due);

        drop(unwritable);
        answers.take(parsed(&whole)).await.unwrap();
        assert_eq!(open_shard(&store, &shard).unwrap(), x_id);
    }
}

/// A broker started from its copy makes no keyring on the strength of an
/// answer that has not reached the copy: the key it would use is the copy's,
/// which may be retired since.
#[tokio::test]
async fn an_answer_does_not_count_before_its_copy_is_written() {
    for one in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let root = LocalCustody::generate().unwrap();
        let (x, _) = sealed(&root, CLUSTER, "t1");
        let (y, y_id) = sealed(&root, CLUSTER, "t1");
        write(dir.path(), &snapshot(vec![("t1", tenant(&[&x], &x))])).unwrap();
        let store = store(root);
        let mut answers = answers(&store, dir.path());
        answers.start_from_copy().await.unwrap();

        let unwritable = Unwritable::new(dir.path());
        let rotated = tenant(&[&y], &y);
        let whole = answer_at(&snapshot(vec![("t1", rotated.clone())]), 7);
        if one {
            let ask = answers.ask("t1");
            answers.take_one(ask, Ok(Some(rotated))).await.unwrap_err();
        } else {
            answers.take(parsed(&whole)).await.unwrap_err();
        }
        let shard = dir.path().join("shard");
        assert!(matches!(
            open_shard(&store, &shard),
            Err(KeyringError::Unanswered(_))
        ));
        assert!(matches!(
            older_keyring(&store, "t1"),
            WrapKey::NotYet(Wait::Answer)
        ));
        assert_eq!(store.applied_view(), (None, Vec::new()));

        drop(unwritable);
        answers.take(parsed(&whole)).await.unwrap();
        assert_eq!(open_shard(&store, &shard).unwrap(), y_id);
        assert_eq!(store.applied_view(), (Some(7), Vec::new()));
    }
}

/// A retire counts only for a tenant the answer counts for, so the first
/// answer after a start from the copy is in use before its retires are
/// noted, and one whose write failed notes none.
#[tokio::test]
async fn an_answer_is_in_use_before_its_retires_are_noted() {
    let dir = tempfile::tempdir().unwrap();
    let root = LocalCustody::generate().unwrap();
    let (x, _) = sealed(&root, CLUSTER, "t1");
    let (y, _) = sealed(&root, CLUSTER, "t1");
    write(dir.path(), &snapshot(vec![("t1", tenant(&[&x], &x))])).unwrap();
    let store = store(root);
    let mut answers = answers(&store, dir.path());
    answers.start_from_copy().await.unwrap();

    let retiring = answer_retiring(&snapshot(vec![("t1", tenant(&[&y], &y))]), 3, "t1", &[&x]);
    let unwritable = Unwritable::new(dir.path());
    answers.take(parsed(&retiring)).await.unwrap_err();
    assert!(store.retired_seen().is_empty());
    drop(unwritable);
    answers.take(parsed(&retiring)).await.unwrap();
    assert_eq!(current_kid(&store, "t1"), y.kid);
    assert!(store.retired_seen().contains(&("t1".into(), x.kid)));
}

/// One tenant's answer writes a copy that also holds what an earlier whole
/// answer could not write. That answer's keys are still not in use, so the
/// same answer again must go through, not pass as unchanged and move `seq`.
#[tokio::test]
async fn one_tenants_write_does_not_hide_a_whole_answer_not_in_use() {
    let dir = tempfile::tempdir().unwrap();
    let root = LocalCustody::generate().unwrap();
    let (x, _) = sealed(&root, CLUSTER, "t1");
    let (y, _) = sealed(&root, CLUSTER, "t1");
    let (z, _) = sealed(&root, CLUSTER, "t2");
    let store = store(root);
    let first = answer_at(&snapshot(vec![("t1", tenant(&[&x], &x))]), 1);
    let mut answers = started(&store, dir.path(), first).await;
    let whole = answer_at(
        &snapshot(vec![
            ("t1", tenant(&[&x, &y], &y)),
            ("t2", tenant(&[&z], &z)),
        ]),
        2,
    );
    let unwritable = Unwritable::new(dir.path());
    answers.take(parsed(&whole)).await.unwrap_err();
    drop(unwritable);

    let ask = answers.ask("t2");
    answers
        .take_one(ask, Ok(Some(tenant(&[&z], &z))))
        .await
        .unwrap();
    assert_eq!(copy_kids(dir.path(), "t1"), kids(&[&x, &y]));
    assert_eq!(current_kid(&store, "t2"), z.kid);
    assert_eq!(current_kid(&store, "t1"), x.kid);
    assert_eq!(store.applied_view(), (Some(1), Vec::new()));

    answers.take(parsed(&whole)).await.unwrap();
    assert_eq!(current_kid(&store, "t1"), y.kid);
    assert_eq!(store.applied_view(), (Some(2), Vec::new()));
}

/// One tenant's answer lists a version noted as retired: no census may drop
/// it while the copy is written, before it is current.
#[tokio::test]
async fn one_tenants_answer_takes_back_a_retire() {
    let dir = tempfile::tempdir().unwrap();
    let root = LocalCustody::generate().unwrap();
    let (x, _) = sealed(&root, CLUSTER, "t1");
    let (y, _) = sealed(&root, CLUSTER, "t1");
    let store = store(root);
    let first = answer(&snapshot(vec![("t1", tenant(&[&x, &y], &x))]));
    let mut answers = started(&store, dir.path(), first).await;
    let retiring = answer_retiring(&snapshot(vec![("t1", tenant(&[&x], &x))]), 3, "t1", &[&y]);
    answers.take(parsed(&retiring)).await.unwrap();
    assert!(!store.retired_seen().is_empty());

    let _unwritable = Unwritable::new(dir.path());
    let ask = answers.ask("t1");
    answers
        .take_one(ask, Ok(Some(tenant(&[&x, &y], &y))))
        .await
        .unwrap_err();
    assert!(store.retired_seen().is_empty());
}

/// An operator can tell a copy that cannot be written from other failures.
#[test]
fn an_unwritten_copy_is_shown() {
    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let handle = recorder.handle();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    metrics::with_local_recorder(&recorder, || {
        runtime.block_on(async {
            let dir = tempfile::tempdir().unwrap();
            let root = LocalCustody::generate().unwrap();
            let (x, _) = sealed(&root, CLUSTER, "t1");
            let store = store(root);
            let mut answers = started(&store, dir.path(), answer(&snapshot(vec![]))).await;
            let keyed = answer(&snapshot(vec![("t1", tenant(&[&x], &x))]));
            let unwritable = Unwritable::new(dir.path());
            let err = answers.take(parsed(&keyed)).await.unwrap_err();
            assert!(
                format!("{err:#}").contains("cannot write the copy"),
                "{err:#}"
            );
            assert!(
                handle
                    .render()
                    .contains("felix_tenant_keys_copy_unwritten 1")
            );
            drop(unwritable);
            answers.take(parsed(&keyed)).await.unwrap();
            assert!(
                handle
                    .render()
                    .contains("felix_tenant_keys_copy_unwritten 0")
            );
        });
    });
}

/// A root key in a KMS that can be away, counting the keys it opened.
struct Kms {
    root: LocalCustody,
    down: std::sync::atomic::AtomicBool,
    asked: std::sync::atomic::AtomicUsize,
}

impl Kms {
    fn new(root: LocalCustody) -> Arc<Self> {
        Arc::new(Self {
            root,
            down: Default::default(),
            asked: Default::default(),
        })
    }

    fn down(&self, down: bool) {
        self.down.store(down, std::sync::atomic::Ordering::SeqCst);
    }

    fn asked(&self) -> usize {
        self.asked.load(std::sync::atomic::Ordering::SeqCst)
    }
}

impl KeyCustody for Kms {
    fn root_id(&self) -> KeyId {
        self.root.root_id()
    }

    fn wrap(&self, key: &SecretKey, context: &[u8]) -> Result<Vec<u8>, KeyError> {
        self.root.wrap(key, context)
    }

    fn unwrap(&self, wrapped: &[u8], context: &[u8]) -> Result<SecretKey, KeyError> {
        self.asked.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        if self.down.load(std::sync::atomic::Ordering::SeqCst) {
            return Err(KeyError::Custody("the KMS timed out".to_owned()));
        }
        self.root.unwrap(wrapped, context)
    }
}

/// Make the keys that did not open due now.
fn reopen_now(answers: &mut Answers) {
    assert!(answers.reopen.at.is_some(), "nothing waits to be opened");
    answers.reopen.at = Some(Instant::now());
}

/// A KMS that is away as a tenant's key rotates leaves the tenant on its
/// older key. Once it is back the same answer brings the new one, after a
/// pause, with the key counter in it or not. Until then every answer is an
/// error and the tenant stays behind.
#[tokio::test]
async fn a_key_that_failed_to_open_opens_from_an_unchanged_answer_later() {
    for seq in [Some(7), None] {
        let dir = tempfile::tempdir().unwrap();
        let root = LocalCustody::generate().unwrap();
        let (x, _) = sealed(&root, CLUSTER, "t1");
        let (y, _) = sealed(&root, CLUSTER, "t1");
        let kms = Kms::new(root);
        let store = store_under(Arc::clone(&kms) as _);
        let at = |snapshot: &Snapshot, seq: Option<u64>| match seq {
            Some(seq) => parsed(&answer_at(snapshot, seq)),
            None => parsed(&answer(snapshot)),
        };
        let mut answers = answers(&store, dir.path());
        let before = snapshot(vec![("t1", tenant(&[&x], &x))]);
        answers.start(at(&before, seq.map(|_| 1))).await.unwrap();

        kms.down(true);
        let rotated = snapshot(vec![("t1", tenant(&[&x, &y], &y))]);
        answers.take(at(&rotated, seq)).await.unwrap_err();
        kms.down(false);
        let asked = kms.asked();
        let err = answers.take(at(&rotated, seq)).await.unwrap_err();
        assert!(format!("{err:#}").contains("the KMS timed out"), "{err:#}");
        assert_eq!(kms.asked(), asked, "asked again within the pause");
        assert_eq!(current_kid(&store, "t1"), x.kid);
        let behind: Vec<_> = seq
            .map(|_| super::super::Behind {
                tenant: "t1".to_owned(),
                seq: 1,
            })
            .into_iter()
            .collect();
        assert_eq!(store.applied_view(), (seq, behind));

        reopen_now(&mut answers);
        answers.take(at(&rotated, seq)).await.unwrap();
        assert_eq!(current_kid(&store, "t1"), y.kid);
        assert_eq!(store.applied_view(), (seq, Vec::new()));
        answers.take(at(&rotated, seq)).await.unwrap();
        assert_eq!(kms.asked(), asked + 1);
    }
}

/// Keys that keep failing are tried less and less often, up to a bound, and
/// a tenant whose key never opens is never counted as answered.
#[tokio::test]
async fn a_key_that_keeps_failing_is_tried_less_often() {
    let dir = tempfile::tempdir().unwrap();
    let root = LocalCustody::generate().unwrap();
    let (x, _) = sealed(&root, CLUSTER, "t1");
    let kms = Kms::new(root);
    let store = store_under(Arc::clone(&kms) as _);
    let mut answers = started(&store, dir.path(), answer_at(&snapshot(vec![]), 1)).await;
    kms.down(true);
    let listed = answer_at(&snapshot(vec![("t1", tenant(&[&x], &x))]), 2);
    answers.take(parsed(&listed)).await.unwrap_err();
    let mut waits = vec![answers.reopen.delay.as_secs()];
    for _ in 0..5 {
        reopen_now(&mut answers);
        answers.take(parsed(&listed)).await.unwrap_err();
        waits.push(answers.reopen.delay.as_secs());
    }
    assert_eq!(waits, [30, 60, 120, 240, 300, 300]);
    assert!(!store.answered.read().contains("t1"));
    assert_eq!(store.applied_view().1.len(), 1);
}

/// A key the control plane no longer lists that a KMS error left out at a
/// start opens later, without a restart: a tenant's and an older version's.
/// It opens the shards wrapped to it, and brings no new keyring.
#[tokio::test]
async fn a_kept_key_left_out_at_a_start_opens_later() {
    let dir = tempfile::tempdir().unwrap();
    let root = LocalCustody::generate().unwrap();
    let (gone, gone_id) = sealed(&root, CLUSTER, "gone");
    let (old, old_id) = sealed(&root, CLUSTER, "t1");
    let kms = Kms::new(root);
    write(
        dir.path(),
        &snapshot(vec![
            ("gone", tenant(&[&gone], &gone)),
            ("t1", tenant(&[&old], &old)),
        ]),
    )
    .unwrap();
    let store = store_under(Arc::clone(&kms) as _);
    // Only what the answer lists has to open at a start, and it lists none.
    let mut answers = answers(&store, dir.path());
    let listed = answer_at(&snapshot(vec![]), 1);
    kms.down(true);
    answers.start(parsed(&listed)).await.unwrap();
    assert!(store.by_id("gone", gone_id).is_none());
    assert!(store.by_id("t1", old_id).is_none());

    kms.down(false);
    let asked = kms.asked();
    answers.take(parsed(&listed)).await.unwrap();
    assert_eq!(kms.asked(), asked, "asked again within the pause");
    reopen_now(&mut answers);
    answers.take(parsed(&listed)).await.unwrap();
    assert!(store.by_id("gone", gone_id).is_some());
    assert!(store.by_id("t1", old_id).is_some());
    assert!(
        matches!(store.wrap_key("gone", None), WrapKey::NotYet(Wait::Answer)),
        "a key no answer names made a keyring"
    );
    assert!(answers.reopen.at.is_none(), "nothing is left to open");
}

/// A key version the control plane lacks, left out for a KMS error, opens
/// later too.
#[tokio::test]
async fn a_kept_version_left_out_for_a_kms_error_opens_later() {
    let dir = tempfile::tempdir().unwrap();
    let root = Arc::new(LocalCustody::generate().unwrap());
    let other = LocalCustody::generate().unwrap();
    let (old, old_id) = sealed(&other, CLUSTER, "t1");
    let (now, now_id) = sealed(&root, CLUSTER, "t1");
    write(
        dir.path(),
        &snapshot(vec![("t1", tenant(&[&old, &now], &now))]),
    )
    .unwrap();
    // The older root's custody is the one that is away.
    let kms = Kms::new(other);
    let store = store_under(Arc::new(RootSet::new(
        root,
        vec![Arc::clone(&kms) as Arc<dyn KeyCustody>],
    )));
    kms.down(true);
    let listed = answer_at(&snapshot(vec![("t1", tenant(&[&now], &now))]), 1);
    let mut answers = started(&store, dir.path(), listed.clone()).await;
    assert!(store.by_id("t1", now_id).is_some());
    assert!(store.by_id("t1", old_id).is_none());
    kms.down(false);
    reopen_now(&mut answers);
    answers.take(parsed(&listed)).await.unwrap();
    assert!(store.by_id("t1", old_id).is_some());
}

/// A tenant whose key opens from an answer about it alone is behind until a
/// whole answer says at which `seq`. The next one does, though it changes
/// nothing, so the tenant's older versions can be retired.
#[tokio::test]
async fn a_tenant_that_recovers_alone_is_behind_only_until_the_next_answer() {
    let dir = tempfile::tempdir().unwrap();
    let root = LocalCustody::generate().unwrap();
    let (x, _) = sealed(&root, CLUSTER, "t1");
    let kms = Kms::new(root);
    let store = store_under(Arc::clone(&kms) as _);
    let mut answers = started(&store, dir.path(), answer_at(&snapshot(vec![]), 1)).await;
    kms.down(true);
    let keys = tenant(&[&x], &x);
    let listed = answer_at(&snapshot(vec![("t1", keys.clone())]), 2);
    answers.take(parsed(&listed)).await.unwrap_err();
    kms.down(false);
    let ask = answers.ask("t1");
    answers.take_one(ask, Ok(Some(keys))).await.unwrap();
    assert_eq!(store.applied_view().1.len(), 1, "it moves no seq");
    answers.take(parsed(&listed)).await.unwrap();
    assert_eq!(store.applied_view(), (Some(2), Vec::new()));
}

/// A tenant is deleted and made again without a key, and then a page from a
/// member that lags names it as encrypting. An answer from before that page
/// changes nothing. One at the same key count or later takes the name back,
/// and the next open asks and finds the tenant plaintext, with no restart.
#[tokio::test]
async fn a_later_answer_takes_back_a_name_from_a_stale_page() {
    let dir = tempfile::tempdir().unwrap();
    let store = store(LocalCustody::generate().unwrap());
    let mut answers = started(&store, dir.path(), answer_at(&snapshot(vec![]), 4)).await;
    store.forget_tenant("t1");
    store.tenant_encrypts("t1", Some(5));
    store.tenant_encrypts("t1", Some(3));
    assert_eq!(store.status("t1"), TenantStatus::Unknown);
    assert_eq!(answers.due(), ["t1"]);
    let ask = answers.ask("t1");
    answers.take_one(ask, Ok(None)).await.unwrap();
    assert_eq!(store.status("t1"), TenantStatus::Unknown);

    let mut none_at = async |seq: Option<u64>| {
        let mut body = answer(&snapshot(vec![]));
        if let Some(seq) = seq {
            body["seq"] = serde_json::json!(seq);
        }
        answers.take(parsed(&body)).await.unwrap();
        assert_eq!(store.status("t1"), TenantStatus::Unknown);
        let due = answers.due();
        for tenant in &due {
            let ask = answers.ask(tenant);
            answers.take_one(ask, Ok(None)).await.unwrap();
        }
        store.status("t1")
    };
    assert_eq!(none_at(Some(4)).await, TenantStatus::Unknown, "older");
    assert_eq!(none_at(None).await, TenantStatus::Unknown, "not dated");
    assert_eq!(none_at(Some(5)).await, TenantStatus::Plaintext);
}

/// A name is taken back only when it is dated, and never for a tenant whose
/// keys the copy holds.
#[tokio::test]
async fn a_name_that_may_be_right_is_kept() {
    let dir = tempfile::tempdir().unwrap();
    let root = LocalCustody::generate().unwrap();
    let (x, _) = sealed(&root, CLUSTER, "held");
    let store = store(root);
    let listed = answer_at(&snapshot(vec![("held", tenant(&[&x], &x))]), 1);
    let mut answers = started(&store, dir.path(), listed).await;
    store.tenant_encrypts("undated", Some(2));
    store.tenant_encrypts("undated", None);
    answers
        .take(parsed(&answer_at(&snapshot(vec![]), 9)))
        .await
        .unwrap();
    assert!(store.listed.read().contains_key("undated"));
    assert!(store.listed.read().contains_key("held"));
    assert_eq!(store.status("held"), TenantStatus::Encrypts);
}
