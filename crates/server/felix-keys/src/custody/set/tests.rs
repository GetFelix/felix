use std::sync::Arc;

use super::*;
use crate::{LocalCustody, SealedTenantKey};

const CONTEXT: &[u8] = b"cluster\0tenant";

#[test]
fn a_set_wraps_under_its_current_root_and_opens_under_either() {
    let old: Arc<dyn KeyCustody> = Arc::new(LocalCustody::generate().unwrap());
    let new: Arc<dyn KeyCustody> = Arc::new(LocalCustody::generate().unwrap());
    let private = crate::HybridPrivateKey::generate().unwrap();
    let under_old = SealedTenantKey::seal(&private, old.as_ref(), CONTEXT).unwrap();

    let set = RootSet::new(Arc::clone(&new), vec![Arc::clone(&old)]);
    assert_eq!(set.root_id(), new.root_id());
    assert_eq!(set.previous_ids(), vec![old.root_id()]);
    let opened = under_old.open(&set, CONTEXT).unwrap();
    assert_eq!(opened.public_key().id(), private.public_key().id());

    let under_new = SealedTenantKey::seal(&private, &set, CONTEXT).unwrap();
    assert_eq!(
        under_new.root(),
        new.root_id(),
        "new seals use the current root"
    );
    assert!(under_new.open(new.as_ref(), CONTEXT).is_ok());
    assert!(
        under_new.open(old.as_ref(), CONTEXT).is_err(),
        "the old root alone does not open it"
    );
}

#[test]
fn a_key_under_a_root_the_set_does_not_hold_is_refused() {
    let other: Arc<dyn KeyCustody> = Arc::new(LocalCustody::generate().unwrap());
    let set = RootSet::new(
        Arc::new(LocalCustody::generate().unwrap()),
        vec![Arc::new(LocalCustody::generate().unwrap())],
    );
    let private = crate::HybridPrivateKey::generate().unwrap();
    let sealed = SealedTenantKey::seal(&private, other.as_ref(), CONTEXT).unwrap();
    assert!(sealed.open(&set, CONTEXT).is_err());
}

#[test]
fn a_rotation_moves_a_key_from_a_previous_root_to_the_current_one() {
    let old: Arc<dyn KeyCustody> = Arc::new(LocalCustody::generate().unwrap());
    let new: Arc<dyn KeyCustody> = Arc::new(LocalCustody::generate().unwrap());
    let set = RootSet::new(Arc::clone(&new), vec![Arc::clone(&old)]);
    let private = crate::HybridPrivateKey::generate().unwrap();
    let sealed = SealedTenantKey::seal(&private, old.as_ref(), CONTEXT).unwrap();
    let moved = sealed.rewrap(&set, &set, CONTEXT).unwrap();
    assert_eq!(moved.root(), new.root_id());
    assert_eq!(moved.id(), sealed.id(), "the tenant key is the same");
    assert!(moved.open(new.as_ref(), CONTEXT).is_ok());
}
