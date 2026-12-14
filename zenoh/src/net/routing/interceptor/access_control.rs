//
// Copyright (c) 2024 ZettaScale Technology
//
// This program and the accompanying materials are made available under the
// terms of the Eclipse Public License 2.0 which is available at
// http://www.eclipse.org/legal/epl-2.0, or the Apache License, Version 2.0
// which is available at https://www.apache.org/licenses/LICENSE-2.0.
//
// SPDX-License-Identifier: EPL-2.0 OR Apache-2.0
//
// Contributors:
//   ZettaScale Zenoh Team, <zenoh@zettascale.tech>
//

//! ⚠️ WARNING ⚠️
//!
//! This module is intended for Zenoh's internal use.
//!
//! [Click here for Zenoh's documentation](https://docs.rs/zenoh/latest/zenoh)

use std::{
    any::Any,
    collections::HashSet,
    iter,
    sync::{
        atomic::{AtomicU32, Ordering},
        Arc,
    },
};

use itertools::Itertools;
use zenoh_config::{
    AclConfig, AclMessage, CertCommonName, InterceptorFlow, InterceptorLink, Interface, Permission,
    Username, ZenohId,
};
use zenoh_keyexpr::{keyexpr, OwnedKeyExpr};
use zenoh_link::LinkAuthId;
use zenoh_protocol::{
    core::ZenohIdProto,
    network::{
        interest::InterestMode, Declare, DeclareBody, Interest, NetworkBodyMut, NetworkMessageMut,
        Push, Request, Response,
    },
    zenoh::{PushBody, RequestBody},
};
use zenoh_result::ZResult;
use zenoh_transport::{multicast::TransportMulticast, unicast::TransportUnicast};

use super::{
    authorization::PolicyEnforcer, EgressInterceptor, IngressInterceptor, InterceptorFactory,
    InterceptorFactoryTrait, InterceptorLinkWrapper, InterceptorTrait,
};
use crate::{
    key_expr::KeyExpr,
    net::routing::interceptor::{authorization::SubjectQuery, InterceptorContext},
};
pub struct AclEnforcer {
    enforcer: Arc<PolicyEnforcer>,
}
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct AuthSubject {
    id: usize,
    name: String,
}

/// What the permissions of one face in one flow are decided from. It is fixed when the
/// interceptors of the face are created, and shared by the enforcer and its [`Cache`] entries.
struct AclContext {
    policy_enforcer: Arc<PolicyEnforcer>,
    subject: Vec<AuthSubject>,
    zid: ZenohIdProto,
    flow: InterceptorFlow,
}

struct EgressAclEnforcer {
    context: Arc<AclContext>,
    unresolved: UnresolvedKeyLog,
    #[cfg(feature = "stats")]
    stats: zenoh_stats::DropStats,
}

/// The log of the messages an ACL enforcer drops because their key expression cannot be resolved
/// (a resolution failure, before any policy decision; denials of resolved keys are unchanged).
/// Without it the drop is silent: a dropped Request is only seen as a final reply without any
/// reply.
///
/// One line at most per [`UnresolvedKeyLog::PERIOD`] for the lifetime of one enforcer instance
/// (one per face and flow: the counts start again when the face or its interceptors are
/// replaced), naming the dropped message and the drops suppressed since the previous line per
/// message kind. Drops after the last line of an enforcer are not reported.
#[derive(Default)]
struct UnresolvedKeyLog {
    /// When the last line was written, and the drops since then per kind of
    /// [`UnresolvedKeyLog::KINDS`].
    state: std::sync::Mutex<(Option<std::time::Instant>, [u64; 7])>,
}

impl UnresolvedKeyLog {
    const PERIOD: std::time::Duration = std::time::Duration::from_secs(10);
    /// The part of a peer-supplied suffix that is logged.
    const SUFFIX_MAX: usize = 64;
    const KINDS: [&'static str; 7] = [
        "Push",
        "Request",
        "Response",
        "ResponseFinal",
        "Interest",
        "Declare",
        "OAM",
    ];

    /// The index of the kind of `msg` in [`UnresolvedKeyLog::KINDS`].
    fn kind(msg: &NetworkMessageMut) -> usize {
        match &msg.body {
            NetworkBodyMut::Push(_) => 0,
            NetworkBodyMut::Request(_) => 1,
            NetworkBodyMut::Response(_) => 2,
            NetworkBodyMut::ResponseFinal(_) => 3,
            NetworkBodyMut::Interest(_) => 4,
            NetworkBodyMut::Declare(_) => 5,
            NetworkBodyMut::OAM(_) => 6,
        }
    }

    /// Counts a drop of `kind`, and returns the drops suppressed since the previous line per
    /// kind if a line is due.
    fn due(&self, now: std::time::Instant, kind: usize) -> Option<[u64; 7]> {
        let mut state = self.state.lock().unwrap();
        if state
            .0
            .is_some_and(|last| now.saturating_duration_since(last) < Self::PERIOD)
        {
            state.1[kind] += 1;
            return None;
        }
        let suppressed = state.1;
        *state = (Some(now), [0; 7]);
        Some(suppressed)
    }

    fn warn(&self, msg: &NetworkMessageMut, flow: &str, zid: &ZenohIdProto) {
        use zenoh_protocol::network::NetworkMessageExt;
        let kind = Self::kind(msg);
        let Some(suppressed) = self.due(std::time::Instant::now(), kind) else {
            return;
        };
        let suppressed: Vec<String> = Self::KINDS
            .iter()
            .zip(suppressed)
            .filter(|(_, n)| *n > 0)
            .map(|(k, n)| format!("{k} {n}"))
            .collect();
        let suppressed = if suppressed.is_empty() {
            "none".to_string()
        } else {
            suppressed.join(", ")
        };
        let key = match msg.wire_expr() {
            Some(w) => {
                let suffix: &str = w.suffix.as_ref();
                let shown: String = suffix.chars().take(Self::SUFFIX_MAX).collect();
                let more = suffix.len() - shown.len();
                format!(
                    "scope {} ({:?}), suffix {:?}{}",
                    w.scope,
                    w.mapping,
                    shown,
                    if more > 0 {
                        format!(" and {more} more bytes")
                    } else {
                        String::new()
                    }
                )
            }
            None => "no key expression".to_string(),
        };
        tracing::warn!(
            "Access control ({flow}, {zid}): dropped a {} whose key expression cannot be \
             resolved on this face ({key}): its expression id is not, or no longer, declared, \
             or the key expression is missing or invalid. Suppressed since the previous line, \
             by kind: {suppressed} (at most one line per {:?} for this face and flow)",
            Self::KINDS[kind],
            Self::PERIOD,
        );
    }
}

impl EgressAclEnforcer {
    #[inline]
    fn cached_result_or_action(
        &self,
        cache: Option<&Cache>,
        action: AclMessage,
        log_msg: &str,
        key_expr: KeyExpr,
    ) -> Permission {
        match cache.map(|cache| cache.permission(action, log_msg)) {
            Some(p) => {
                match p {
                    Permission::Allow => tracing::trace!(
                        "Using cached result: {} is authorized to {} on {}",
                        self.context.zid(),
                        log_msg,
                        key_expr
                    ),
                    Permission::Deny => tracing::trace!(
                        "Using cached result: {} is unauthorized to {} on {}",
                        self.context.zid(),
                        log_msg,
                        key_expr
                    ),
                }
                p
            }
            None => self.context.action(action, log_msg, &key_expr),
        }
    }

    fn filter_message(
        &self,
        msg: &mut NetworkMessageMut,
        ctx: &mut dyn InterceptorContext,
    ) -> bool {
        let cache = ctx
            .get_cache(msg)
            .and_then(|i| match i.downcast_ref::<Cache>() {
                Some(c) => Some(c),
                None => {
                    tracing::debug!("Cache content type is incorrect");
                    None
                }
            });

        match &msg.body {
            NetworkBodyMut::Request(Request {
                payload: RequestBody::Query(_),
                ..
            }) => {
                let Some(token) = ctx.full_keyexpr(msg) else {
                    self.unresolved.warn(msg, "egress", self.context.zid());
                    return false;
                };
                if self.cached_result_or_action(cache, AclMessage::Query, "Query (egress)", token)
                    == Permission::Deny
                {
                    return false;
                }
            }
            NetworkBodyMut::Response(Response { .. }) => {
                let Some(token) = ctx.full_keyexpr(msg) else {
                    self.unresolved.warn(msg, "egress", self.context.zid());
                    return false;
                };
                if self.cached_result_or_action(cache, AclMessage::Reply, "Reply (egress)", token)
                    == Permission::Deny
                {
                    return false;
                }
            }
            NetworkBodyMut::Push(Push {
                payload: PushBody::Put(_),
                ..
            }) => {
                let Some(token) = ctx.full_keyexpr(msg) else {
                    self.unresolved.warn(msg, "egress", self.context.zid());
                    return false;
                };
                if self.cached_result_or_action(cache, AclMessage::Put, "Put (egress)", token)
                    == Permission::Deny
                {
                    return false;
                }
            }
            NetworkBodyMut::Push(Push {
                payload: PushBody::Del(_),
                ..
            }) => {
                let Some(token) = ctx.full_keyexpr(msg) else {
                    self.unresolved.warn(msg, "egress", self.context.zid());
                    return false;
                };
                if self.cached_result_or_action(cache, AclMessage::Delete, "Delete (egress)", token)
                    == Permission::Deny
                {
                    return false;
                }
            }
            NetworkBodyMut::Declare(Declare {
                body: DeclareBody::DeclareSubscriber(_),
                ..
            }) => {
                let Some(token) = ctx.full_keyexpr(msg) else {
                    self.unresolved.warn(msg, "egress", self.context.zid());
                    return false;
                };
                if self.cached_result_or_action(
                    cache,
                    AclMessage::DeclareSubscriber,
                    "Declare Subscriber (egress)",
                    token,
                ) == Permission::Deny
                {
                    return false;
                }
            }
            NetworkBodyMut::Declare(Declare {
                body: DeclareBody::UndeclareSubscriber(_),
                ..
            }) => {
                let Some(token) = ctx.full_keyexpr(msg) else {
                    self.unresolved.warn(msg, "egress", self.context.zid());
                    return false;
                };
                // Undeclaration filtering diverges between ingress and egress:
                // in egress the keyexpr has to be provided in the RoutingContext
                if self.cached_result_or_action(
                    cache,
                    AclMessage::DeclareSubscriber,
                    "Undeclare Subscriber (egress)",
                    token,
                ) == Permission::Deny
                {
                    return false;
                }
            }
            NetworkBodyMut::Declare(Declare {
                body: DeclareBody::DeclareQueryable(_),
                ..
            }) => {
                let Some(token) = ctx.full_keyexpr(msg) else {
                    self.unresolved.warn(msg, "egress", self.context.zid());
                    return false;
                };
                if self.cached_result_or_action(
                    cache,
                    AclMessage::DeclareQueryable,
                    "Declare Queryable (egress)",
                    token,
                ) == Permission::Deny
                {
                    return false;
                }
            }
            NetworkBodyMut::Declare(Declare {
                body: DeclareBody::UndeclareQueryable(_),
                ..
            }) => {
                let Some(token) = ctx.full_keyexpr(msg) else {
                    self.unresolved.warn(msg, "egress", self.context.zid());
                    return false;
                };
                // Undeclaration filtering diverges between ingress and egress:
                // in egress the keyexpr has to be provided in the RoutingContext
                if self.cached_result_or_action(
                    cache,
                    AclMessage::DeclareQueryable,
                    "Undeclare Queryable (egress)",
                    token,
                ) == Permission::Deny
                {
                    return false;
                }
            }
            NetworkBodyMut::Declare(Declare {
                body: DeclareBody::DeclareToken(_),
                ..
            }) => {
                let Some(token) = ctx.full_keyexpr(msg) else {
                    self.unresolved.warn(msg, "egress", self.context.zid());
                    return false;
                };
                if self.cached_result_or_action(
                    cache,
                    AclMessage::LivelinessToken,
                    "Liveliness Token (egress)",
                    token,
                ) == Permission::Deny
                {
                    return false;
                }
            }
            NetworkBodyMut::Declare(Declare {
                body: DeclareBody::UndeclareToken(_),
                ..
            }) => {
                let Some(token) = ctx.full_keyexpr(msg) else {
                    self.unresolved.warn(msg, "egress", self.context.zid());
                    return false;
                };
                // Undeclaration filtering diverges between ingress and egress:
                // in egress the keyexpr has to be provided in the RoutingContext
                if self.cached_result_or_action(
                    cache,
                    AclMessage::LivelinessToken,
                    "Undeclare Liveliness Token (egress)",
                    token,
                ) == Permission::Deny
                {
                    return false;
                }
            }
            NetworkBodyMut::Interest(Interest {
                mode: InterestMode::Current,
                options,
                ..
            }) if options.tokens() => {
                let Some(token) = ctx.full_keyexpr(msg) else {
                    self.unresolved.warn(msg, "egress", self.context.zid());
                    return false;
                };
                if self.cached_result_or_action(
                    cache,
                    AclMessage::LivelinessQuery,
                    "Liveliness Query (egress)",
                    token,
                ) == Permission::Deny
                {
                    return false;
                }
            }
            NetworkBodyMut::Interest(Interest {
                mode: InterestMode::Future | InterestMode::CurrentFuture,
                options,
                ..
            }) if options.tokens() => {
                let Some(token) = ctx.full_keyexpr(msg) else {
                    self.unresolved.warn(msg, "egress", self.context.zid());
                    return false;
                };
                if self.cached_result_or_action(
                    cache,
                    AclMessage::DeclareLivelinessSubscriber,
                    "Declare Liveliness Subscriber (egress)",
                    token,
                ) == Permission::Deny
                {
                    return false;
                }
            }
            NetworkBodyMut::Interest(Interest {
                mode: InterestMode::Final,
                options,
                ..
            }) if options.tokens() => {
                let Some(token) = ctx.full_keyexpr(msg) else {
                    self.unresolved.warn(msg, "egress", self.context.zid());
                    return false;
                };
                // Note: options are set for InterestMode::Final for internal use only by egress interceptors.

                // InterestMode::Final filtering diverges between ingress and egress:
                // in egress the keyexpr has to be provided in the RoutingContext
                if self.cached_result_or_action(
                    cache,
                    AclMessage::DeclareLivelinessSubscriber,
                    "Undeclare Liveliness Subscriber (egress)",
                    token,
                ) == Permission::Deny
                {
                    return false;
                }
            }
            // Unfiltered Declare messages
            NetworkBodyMut::Declare(Declare {
                body: DeclareBody::DeclareKeyExpr(_),
                ..
            })
            | NetworkBodyMut::Declare(Declare {
                body: DeclareBody::DeclareFinal(_),
                ..
            }) => {}
            // Unfiltered Undeclare messages
            NetworkBodyMut::Declare(Declare {
                body: DeclareBody::UndeclareKeyExpr(_),
                ..
            }) => {}
            // Unfiltered remaining message types
            NetworkBodyMut::Interest(_)
            | NetworkBodyMut::OAM(_)
            | NetworkBodyMut::ResponseFinal(_) => {}
        }
        true
    }
}

struct IngressAclEnforcer {
    context: Arc<AclContext>,
    unresolved: UnresolvedKeyLog,
    #[cfg(feature = "stats")]
    stats: zenoh_stats::DropStats,
}

impl IngressAclEnforcer {
    #[inline]
    fn cached_result_or_action(
        &self,
        cache: Option<&Cache>,
        action: AclMessage,
        log_msg: &str,
        key_expr: KeyExpr,
    ) -> Permission {
        match cache.map(|cache| cache.permission(action, log_msg)) {
            Some(p) => {
                match p {
                    Permission::Allow => tracing::trace!(
                        "Using cached result: {} is authorized to {} on {}",
                        self.context.zid(),
                        log_msg,
                        key_expr
                    ),
                    Permission::Deny => tracing::trace!(
                        "Using cached result: {} is unauthorized to {} on {}",
                        self.context.zid(),
                        log_msg,
                        key_expr
                    ),
                }
                p
            }
            None => self.context.action(action, log_msg, &key_expr),
        }
    }

    #[inline]
    fn cached_result_or_action_undecl(
        &self,
        cache: Option<&Cache>,
        action: AclMessage,
        log_msg: &str,
        key_expr: Option<KeyExpr>,
    ) -> Permission {
        match cache.map(|cache| cache.permission(action, log_msg)) {
            Some(p) => {
                match p {
                    Permission::Allow => tracing::trace!(
                        "Using cached result: {} is authorized to {} on {:?}",
                        self.context.zid(),
                        log_msg,
                        key_expr
                    ),
                    Permission::Deny => tracing::trace!(
                        "Using cached result: {} is unauthorized to {} on {:?}",
                        self.context.zid(),
                        log_msg,
                        key_expr
                    ),
                }
                p
            }
            None => {
                // Undeclarations in ingress are only filtered if the ext_wire_expr is set.
                // If it's not set, we let the undeclaration pass, it will be rejected by the routing logic
                // if its associated declaration was denied.
                match key_expr {
                    Some(token) => self.context.action(action, log_msg, &token),
                    None => Permission::Allow,
                }
            }
        }
    }

    fn filter_message(
        &self,
        msg: &mut NetworkMessageMut,
        ctx: &mut dyn InterceptorContext,
    ) -> bool {
        let cache = ctx
            .get_cache(msg)
            .and_then(|i| match i.downcast_ref::<Cache>() {
                Some(c) => Some(c),
                None => {
                    tracing::debug!("Cache content type is incorrect");
                    None
                }
            });

        match &msg.body {
            NetworkBodyMut::Request(Request {
                payload: RequestBody::Query(_),
                ..
            }) => {
                let Some(token) = ctx.full_keyexpr(msg) else {
                    self.unresolved.warn(msg, "ingress", self.context.zid());
                    return false;
                };
                if self.cached_result_or_action(cache, AclMessage::Query, "Query (ingress)", token)
                    == Permission::Deny
                {
                    return false;
                }
            }
            NetworkBodyMut::Response(Response { .. }) => {
                let Some(token) = ctx.full_keyexpr(msg) else {
                    self.unresolved.warn(msg, "ingress", self.context.zid());
                    return false;
                };
                if self.cached_result_or_action(cache, AclMessage::Reply, "Reply (ingress)", token)
                    == Permission::Deny
                {
                    return false;
                }
            }
            NetworkBodyMut::Push(Push {
                payload: PushBody::Put(_),
                ..
            }) => {
                let Some(token) = ctx.full_keyexpr(msg) else {
                    self.unresolved.warn(msg, "ingress", self.context.zid());
                    return false;
                };
                if self.cached_result_or_action(cache, AclMessage::Put, "Put (ingress)", token)
                    == Permission::Deny
                {
                    return false;
                }
            }
            NetworkBodyMut::Push(Push {
                payload: PushBody::Del(_),
                ..
            }) => {
                let Some(token) = ctx.full_keyexpr(msg) else {
                    self.unresolved.warn(msg, "ingress", self.context.zid());
                    return false;
                };
                if self.cached_result_or_action(
                    cache,
                    AclMessage::Delete,
                    "Delete (ingress)",
                    token,
                ) == Permission::Deny
                {
                    return false;
                }
            }
            NetworkBodyMut::Declare(Declare {
                body: DeclareBody::DeclareSubscriber(_),
                ..
            }) => {
                let Some(token) = ctx.full_keyexpr(msg) else {
                    self.unresolved.warn(msg, "ingress", self.context.zid());
                    return false;
                };
                if self.cached_result_or_action(
                    cache,
                    AclMessage::DeclareSubscriber,
                    "Declare Subscriber (ingress)",
                    token,
                ) == Permission::Deny
                {
                    return false;
                }
            }
            NetworkBodyMut::Declare(Declare {
                body: DeclareBody::UndeclareSubscriber(_),
                ..
            }) => {
                // Undeclaration filtering diverges between ingress and egress:
                // Undeclarations in ingress are only filtered if the ext_wire_expr is set.
                // If it's not set, we let the undeclaration pass, it will be rejected by the routing logic
                // if its associated declaration was denied.
                if self.cached_result_or_action_undecl(
                    cache,
                    AclMessage::DeclareSubscriber,
                    "Undeclare Subscriber (ingress)",
                    ctx.full_keyexpr(msg),
                ) == Permission::Deny
                {
                    return false;
                }
            }
            NetworkBodyMut::Declare(Declare {
                body: DeclareBody::DeclareQueryable(_),
                ..
            }) => {
                let Some(token) = ctx.full_keyexpr(msg) else {
                    self.unresolved.warn(msg, "ingress", self.context.zid());
                    return false;
                };
                if self.cached_result_or_action(
                    cache,
                    AclMessage::DeclareQueryable,
                    "Declare Queryable (ingress)",
                    token,
                ) == Permission::Deny
                {
                    return false;
                }
            }
            NetworkBodyMut::Declare(Declare {
                body: DeclareBody::UndeclareQueryable(_),
                ..
            }) => {
                // Undeclaration filtering diverges between ingress and egress:
                // Undeclarations in ingress are only filtered if the ext_wire_expr is set.
                // If it's not set, we let the undeclaration pass, it will be rejected by the routing logic
                // if its associated declaration was denied.
                if self.cached_result_or_action_undecl(
                    cache,
                    AclMessage::DeclareQueryable,
                    "Undeclare Queryable (ingress)",
                    ctx.full_keyexpr(msg),
                ) == Permission::Deny
                {
                    return false;
                }
            }
            NetworkBodyMut::Declare(Declare {
                body: DeclareBody::DeclareToken(_),
                ..
            }) => {
                let Some(token) = ctx.full_keyexpr(msg) else {
                    self.unresolved.warn(msg, "ingress", self.context.zid());
                    return false;
                };
                if self.cached_result_or_action(
                    cache,
                    AclMessage::LivelinessToken,
                    "Liveliness Token (ingress)",
                    token,
                ) == Permission::Deny
                {
                    return false;
                }
            }

            NetworkBodyMut::Declare(Declare {
                body: DeclareBody::UndeclareToken(_),
                ..
            }) => {
                // Undeclaration filtering diverges between ingress and egress:
                // Undeclarations in ingress are only filtered if the ext_wire_expr is set.
                // If it's not set, we let the undeclaration pass, it will be rejected by the routing logic
                // if its associated declaration was denied.
                if self.cached_result_or_action_undecl(
                    cache,
                    AclMessage::LivelinessToken,
                    "Undeclare Liveliness Token (ingress)",
                    ctx.full_keyexpr(msg),
                ) == Permission::Deny
                {
                    return false;
                }
            }
            NetworkBodyMut::Interest(Interest {
                mode: InterestMode::Current,
                options,
                ..
            }) if options.tokens() => {
                let Some(token) = ctx.full_keyexpr(msg) else {
                    self.unresolved.warn(msg, "ingress", self.context.zid());
                    return false;
                };
                if self.cached_result_or_action(
                    cache,
                    AclMessage::LivelinessQuery,
                    "Liveliness Query (ingress)",
                    token,
                ) == Permission::Deny
                {
                    return false;
                }
            }
            NetworkBodyMut::Interest(Interest {
                mode: InterestMode::Future | InterestMode::CurrentFuture,
                options,
                ..
            }) if options.tokens() => {
                let Some(token) = ctx.full_keyexpr(msg) else {
                    self.unresolved.warn(msg, "ingress", self.context.zid());
                    return false;
                };
                if self.cached_result_or_action(
                    cache,
                    AclMessage::DeclareLivelinessSubscriber,
                    "Declare Liveliness Subscriber (ingress)",
                    token,
                ) == Permission::Deny
                {
                    return false;
                }
            }
            NetworkBodyMut::Interest(Interest {
                mode: InterestMode::Final,
                ..
            }) => {
                // InterestMode::Final filtering diverges between ingress and egress:
                // InterestMode::Final ingress is always allowed, it will be rejected by routing logic if its associated Interest was denied
            }
            // Unfiltered Declare messages
            NetworkBodyMut::Declare(Declare {
                body: DeclareBody::DeclareKeyExpr(_),
                ..
            })
            | NetworkBodyMut::Declare(Declare {
                body: DeclareBody::DeclareFinal(_),
                ..
            }) => {}
            // Unfiltered Undeclare messages
            NetworkBodyMut::Declare(Declare {
                body: DeclareBody::UndeclareKeyExpr(_),
                ..
            }) => {}
            // Unfiltered remaining message types
            NetworkBodyMut::Interest(_)
            | NetworkBodyMut::OAM(_)
            | NetworkBodyMut::ResponseFinal(_) => {}
        }
        true
    }
}

pub(crate) fn acl_interceptor_factories(
    acl_config: &AclConfig,
) -> ZResult<Vec<InterceptorFactory>> {
    let mut res: Vec<InterceptorFactory> = vec![];

    if acl_config.enabled {
        let mut policy_enforcer = PolicyEnforcer::new();
        match policy_enforcer.init(acl_config) {
            Ok(_) => {
                tracing::debug!("Access control is enabled");
                res.push(Box::new(AclEnforcer {
                    enforcer: Arc::new(policy_enforcer),
                }))
            }
            Err(e) => bail!("Access control not enabled due to: {}", e),
        }
    } else {
        tracing::debug!("Access control is disabled");
    }

    Ok(res)
}

impl AclEnforcer {
    /// Selects the configured subjects that one of the combinations of the given attributes of a
    /// transport matches, each subject once.
    ///
    /// A subject is one entry of the policy map and decides the same whichever combination
    /// selected it. A link that reports several network interfaces selects the same subjects once
    /// per interface: kept once per combination, every permission check that ends in a denial
    /// would walk the same rule trees once per interface.
    fn auth_subjects(
        &self,
        username: Option<Username>,
        interfaces: Vec<Option<Interface>>,
        cert_common_names: Vec<Option<CertCommonName>>,
        link_protocols: Vec<Option<InterceptorLink>>,
        zid: ZenohId,
    ) -> Vec<AuthSubject> {
        let mut auth_subjects = Vec::new();
        let mut auth_subject_ids = HashSet::new();

        for ((((username, interface), cert_common_name), link_protocol), zid) in
            iter::once(username)
                .cartesian_product(interfaces)
                .cartesian_product(cert_common_names)
                .cartesian_product(link_protocols)
                .cartesian_product(iter::once(Some(zid)))
        {
            let query = SubjectQuery {
                interface,
                cert_common_name,
                username,
                link_protocol,
                zid,
            };

            for entry in self.enforcer.subject_store.query(&query) {
                if auth_subject_ids.insert(entry.id) {
                    auth_subjects.push(AuthSubject {
                        id: entry.id,
                        name: format!("{query}"),
                    });
                }
            }
        }
        auth_subjects
    }
}

impl InterceptorFactoryTrait for AclEnforcer {
    fn new_transport_unicast(
        &self,
        transport: &TransportUnicast,
    ) -> (Option<IngressInterceptor>, Option<EgressInterceptor>) {
        let auth_ids = match transport.get_auth_ids() {
            Ok(auth_ids) => auth_ids,
            Err(err) => {
                tracing::error!("Couldn't get Transport Auth IDs: {}", err);
                return (None, None);
            }
        };

        let mut cert_common_names = Vec::new();
        let mut link_protocols = Vec::new();
        let username = auth_ids.username().cloned().map(Username);
        let zid: ZenohId = (*auth_ids.zid()).into();

        for auth_id in auth_ids.link_auth_ids() {
            match auth_id {
                LinkAuthId::Tls(value) => {
                    cert_common_names.push(value.as_ref().map(|v| CertCommonName(v.clone())));
                }
                LinkAuthId::Quic(value) => {
                    cert_common_names.push(value.as_ref().map(|v| CertCommonName(v.clone())));
                }
                _ => {}
            }
            link_protocols.push(Some(InterceptorLinkWrapper::from(auth_id).0));
        }
        if cert_common_names.is_empty() {
            cert_common_names.push(None);
        }

        let links = match transport.get_links() {
            Ok(links) => links,
            Err(err) => {
                tracing::error!("Couldn't get Transport links: {}", err);
                return (None, None);
            }
        };
        let mut interfaces = links
            .into_iter()
            .flat_map(|link| {
                link.interfaces
                    .into_iter()
                    .map(|interface| Some(Interface(interface)))
            })
            .collect::<Vec<_>>();
        if interfaces.is_empty() {
            interfaces.push(None);
        } else if interfaces.len() > 1 {
            tracing::warn!("Transport returned multiple network interfaces, current ACL logic might incorrectly apply filters in this case!");
        }

        let auth_subjects =
            self.auth_subjects(username, interfaces, cert_common_names, link_protocols, zid);

        let zid = match transport.get_zid() {
            Ok(zid) => zid,
            Err(err) => {
                tracing::error!("Couldn't get Transport zid: {}", err);
                return (None, None);
            }
        };
        if auth_subjects.is_empty() {
            tracing::info!(
                "{zid} did not match any configured ACL subject. Default permission `{:?}` will be applied on all messages",
                self.enforcer.default_permission
            );
        }
        #[cfg(feature = "stats")]
        let Ok(stats) = transport
            .get_stats()
            .map(|stats| stats.drop_stats(zenoh_stats::ReasonLabel::AccessControl))
        else {
            // `get_stats` returning an error means the transport is closed
            return (None, None);
        };
        let ingress_interceptor = Box::new(IngressAclEnforcer {
            unresolved: UnresolvedKeyLog::default(),
            context: Arc::new(AclContext {
                policy_enforcer: self.enforcer.clone(),
                subject: auth_subjects.clone(),
                zid,
                flow: InterceptorFlow::Ingress,
            }),
            #[cfg(feature = "stats")]
            stats: stats.clone(),
        });
        let egress_interceptor = Box::new(EgressAclEnforcer {
            unresolved: UnresolvedKeyLog::default(),
            context: Arc::new(AclContext {
                policy_enforcer: self.enforcer.clone(),
                subject: auth_subjects,
                zid,
                flow: InterceptorFlow::Egress,
            }),
            #[cfg(feature = "stats")]
            stats: stats.clone(),
        });
        (
            self.enforcer
                .interface_enabled
                .ingress
                .then_some(ingress_interceptor),
            self.enforcer
                .interface_enabled
                .egress
                .then_some(egress_interceptor),
        )
    }

    fn new_transport_multicast(
        &self,
        _transport: &TransportMulticast,
    ) -> Option<EgressInterceptor> {
        tracing::debug!("Transport Multicast is disabled in interceptor");
        None
    }

    fn new_peer_multicast(&self, _transport: &TransportMulticast) -> Option<IngressInterceptor> {
        tracing::debug!("Peer Multicast is disabled in interceptor");
        None
    }
}

/// The permissions of one face in one flow on one key expression, each decided on first use.
///
/// An entry is created for every key expression that is declared to or by a face, while the
/// routing tables are write-locked, and a face typically exchanges one or two kinds of message
/// on a key expression (e.g. only `DeclareQueryable` and `Query` for a queryable). Deciding the
/// nine permissions when the entry is created would walk the rule trees of every subject of the
/// face eighteen times (both flows) for each key expression, under that lock.
///
/// A permission is decided from the entry alone: the [`AclContext`] of the enforcer that created
/// the entry and the key expression the entry was created for, both immutable. It therefore does
/// not depend on when it is decided, on the message that needs it or on the enforcer that asks
/// for it, and deciding it again gives the same result.
struct Cache {
    context: Arc<AclContext>,
    key_expr: OwnedKeyExpr,
    /// Two bits per [`AclMessage`]: [`Cache::RESOLVED`] and [`Cache::ALLOW`], shifted by
    /// [`Cache::shift`]. A permission is published with a single `fetch_or`, so the two bits of a
    /// message are never observed apart, and concurrent first uses publish the same bits.
    permissions: AtomicU32,
}

impl Cache {
    const RESOLVED: u32 = 0b01;
    const ALLOW: u32 = 0b10;

    fn new(context: &Arc<AclContext>, key_expr: &keyexpr) -> Self {
        Cache {
            context: context.clone(),
            key_expr: key_expr.into(),
            permissions: AtomicU32::new(0),
        }
    }

    const fn shift(action: AclMessage) -> u32 {
        2 * match action {
            AclMessage::Put => 0,
            AclMessage::Delete => 1,
            AclMessage::DeclareSubscriber => 2,
            AclMessage::Query => 3,
            AclMessage::DeclareQueryable => 4,
            AclMessage::Reply => 5,
            AclMessage::LivelinessToken => 6,
            AclMessage::DeclareLivelinessSubscriber => 7,
            AclMessage::LivelinessQuery => 8,
        }
    }

    /// The permission of `action` on the key expression of this entry, decided on first use.
    ///
    /// Nothing is held while the permission is decided: threads that need the same permission
    /// at the same time each decide it.
    fn permission(&self, action: AclMessage, log_msg: &str) -> Permission {
        let shift = Self::shift(action);
        // The bits carry the whole value: there is nothing else to synchronise with.
        let bits = self.permissions.load(Ordering::Relaxed) >> shift;
        if bits & Self::RESOLVED != 0 {
            return if bits & Self::ALLOW != 0 {
                Permission::Allow
            } else {
                Permission::Deny
            };
        }
        let permission = self.context.action(action, log_msg, &self.key_expr);
        let bits = match permission {
            Permission::Allow => Self::RESOLVED | Self::ALLOW,
            Permission::Deny => Self::RESOLVED,
        };
        self.permissions.fetch_or(bits << shift, Ordering::Relaxed);
        permission
    }
}

impl InterceptorTrait for IngressAclEnforcer {
    fn compute_keyexpr_cache(&self, key_expr: &keyexpr) -> Option<Box<dyn Any + Send + Sync>> {
        Some(Box::new(Cache::new(&self.context, key_expr)))
    }

    fn intercept(&self, msg: &mut NetworkMessageMut, ctx: &mut dyn InterceptorContext) -> bool {
        let allowed = self.filter_message(msg, ctx);
        #[cfg(feature = "stats")]
        if !allowed {
            self.stats.observe_network_message_dropped_payload(
                super::stats_direction(InterceptorFlow::Ingress),
                msg,
            );
        }
        allowed
    }
}

impl InterceptorTrait for EgressAclEnforcer {
    fn compute_keyexpr_cache(&self, key_expr: &keyexpr) -> Option<Box<dyn Any + Send + Sync>> {
        Some(Box::new(Cache::new(&self.context, key_expr)))
    }

    fn intercept(&self, msg: &mut NetworkMessageMut, ctx: &mut dyn InterceptorContext) -> bool {
        let allowed = self.filter_message(msg, ctx);
        #[cfg(feature = "stats")]
        if !allowed {
            self.stats.observe_network_message_dropped_payload(
                super::stats_direction(InterceptorFlow::Egress),
                msg,
            );
        }
        allowed
    }
}

pub trait AclActionMethods {
    fn policy_enforcer(&self) -> &PolicyEnforcer;
    fn zid(&self) -> &ZenohIdProto;
    fn flow(&self) -> InterceptorFlow;
    fn authn_ids(&self) -> &Vec<AuthSubject>;
    fn action(&self, action: AclMessage, log_msg: &str, key_expr: &keyexpr) -> Permission {
        let policy_enforcer = self.policy_enforcer();
        let authn_ids = self.authn_ids();
        let zid = self.zid();
        let mut decision = policy_enforcer.default_permission;
        for subject in authn_ids {
            match policy_enforcer.policy_decision_point(subject.id, self.flow(), action, key_expr) {
                Ok(Permission::Allow) => {
                    tracing::trace!(
                        "{} on {} is authorized to {} on {}",
                        zid,
                        subject.name,
                        log_msg,
                        key_expr
                    );
                    decision = Permission::Allow;
                    break;
                }
                Ok(Permission::Deny) => {
                    tracing::trace!(
                        "{} on {} is unauthorized to {} on {}",
                        zid,
                        subject.name,
                        log_msg,
                        key_expr
                    );

                    decision = Permission::Deny;
                    continue;
                }
                Err(e) => {
                    tracing::debug!(
                        "{} on {} has an authorization error to {} on {}: {}",
                        zid,
                        subject.name,
                        log_msg,
                        key_expr,
                        e
                    );
                    return Permission::Deny;
                }
            }
        }
        decision
    }
}

impl AclActionMethods for AclContext {
    fn policy_enforcer(&self) -> &PolicyEnforcer {
        &self.policy_enforcer
    }

    fn zid(&self) -> &ZenohIdProto {
        &self.zid
    }

    fn flow(&self) -> InterceptorFlow {
        self.flow
    }

    fn authn_ids(&self) -> &Vec<AuthSubject> {
        &self.subject
    }
}

#[cfg(test)]
mod tests;
