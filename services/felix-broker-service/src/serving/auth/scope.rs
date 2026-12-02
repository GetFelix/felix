//! A verified token's tenant and grants, with the publish grants found in
//! them.

use felix_authz::{Action, Namespace, PermissionMatcher, StreamName, TenantId, stream_resource};

/// What a context may do: its tenant, its matcher, and the streams the
/// matcher was found to allow publishing to.
///
/// The fields are private so the memo can never outlive its matcher. A
/// context with another matcher needs a new `Scope`, which starts with an
/// empty memo, and a struct update of an `AuthContext` moves the matcher and
/// its memo together or not at all.
pub(crate) struct Scope {
    tenant_id: String,
    matcher: PermissionMatcher,
    publish_grants: parking_lot::Mutex<Vec<(Box<str>, Box<str>)>>,
}

/// More than a producer usually writes to on one stream; past it the oldest
/// is forgotten.
const PUBLISH_GRANTS: usize = 4;

impl Scope {
    pub(crate) fn new(tenant_id: String, matcher: PermissionMatcher) -> Self {
        Self {
            tenant_id,
            matcher,
            publish_grants: parking_lot::Mutex::default(),
        }
    }

    pub(crate) fn tenant_id(&self) -> &str {
        &self.tenant_id
    }

    pub(crate) fn matcher(&self) -> &PermissionMatcher {
        &self.matcher
    }

    pub(crate) fn into_matcher(self) -> PermissionMatcher {
        self.matcher
    }

    /// Whether the matcher allows `action` on `namespace/stream` of this
    /// tenant; the caller has checked the request names it. A publish
    /// allowed once is answered from memory: the matcher never changes, and
    /// revocation and expiry end the session without consulting it.
    pub(crate) fn allows_stream(&self, action: Action, namespace: &str, stream: &str) -> bool {
        let publish = action == Action::StreamPublish;
        if publish
            && self
                .publish_grants
                .lock()
                .iter()
                .any(|(ns, st)| &**ns == namespace && &**st == stream)
        {
            return true;
        }
        let resource = stream_resource(
            &TenantId::new(self.tenant_id.as_str()),
            &Namespace::new(namespace),
            &StreamName::new(stream),
        );
        let allowed = self.matcher.allows(action, &resource);
        if publish && allowed {
            let mut grants = self.publish_grants.lock();
            if grants.len() == PUBLISH_GRANTS {
                grants.remove(0);
            }
            grants.push((namespace.into(), stream.into()));
        }
        allowed
    }
}

/// A fresh memo: grants are found again from the same matcher.
impl Clone for Scope {
    fn clone(&self) -> Self {
        Self::new(self.tenant_id.clone(), self.matcher.clone())
    }
}
