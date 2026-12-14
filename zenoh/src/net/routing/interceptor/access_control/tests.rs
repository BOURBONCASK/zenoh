//
// Copyright (c) 2026 ZettaScale Technology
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

use std::{
    any::Any,
    collections::{BTreeSet, HashSet},
    iter,
    str::FromStr,
    sync::{atomic::Ordering, Arc, Barrier},
    time::{Duration, Instant},
};

use itertools::Itertools;
use tokio::time::timeout;
use zenoh_config::{
    AclMessage, CertCommonName, Config, InterceptorFlow, InterceptorLink, Interface, Permission,
    Username, ZenohId,
};
use zenoh_keyexpr::{keyexpr, OwnedKeyExpr};
use zenoh_link::EndPoint;
use zenoh_protocol::{
    core::ZenohIdProto,
    network::{
        interest::{InterestMode, InterestOptions},
        Declare, DeclareBody, DeclareFinal, DeclareKeyExpr, DeclareQueryable, DeclareSubscriber,
        DeclareToken, Interest, NetworkBody, NetworkMessage, NetworkMessageMut, Oam, Push, Request,
        Response, ResponseFinal, UndeclareKeyExpr, UndeclareQueryable, UndeclareSubscriber,
        UndeclareToken,
    },
    zenoh::{Del, PushBody, Put, Query, RequestBody},
};

use super::{
    AclContext, AclEnforcer, AuthSubject, Cache, EgressAclEnforcer, IngressAclEnforcer,
    UnresolvedKeyLog,
};
use crate::{
    config::WhatAmI,
    net::routing::{
        dispatcher::face::Face,
        interceptor::{
            authorization::{PolicyEnforcer, SubjectQuery},
            tests as interceptor_tests, Interceptor, InterceptorContext, InterceptorFactory,
            InterceptorTrait, InterceptorsChain,
        },
    },
    open,
};

/// An access control shaped like the one of a router that bridges a device to a fleet service:
/// everything is denied by default; one subject is selected by link protocol and interface (the
/// device's own network), one by link protocol alone (the uplink), one by user name; allow and
/// deny rules use wildcards, with and without a namespace in front of the key.
const FLEET_SHAPED_ACL: &str = r#"{
    enabled: true,
    default_permission: "deny",
    subjects: [
        { id: "local_link", link_protocols: ["tcp"], interfaces: ["eth0"] },
        { id: "uplink", link_protocols: ["quic"] },
        { id: "operator", usernames: ["operator"] },
    ],
    rules: [
        {
            id: "allow_fleet",
            permission: "allow",
            flows: ["ingress", "egress"],
            messages: [
                "put", "delete", "declare_subscriber", "query", "reply", "declare_queryable",
                "liveliness_token", "liveliness_query", "declare_liveliness_subscriber",
            ],
            key_exprs: ["fleet/**", "**/fleet/**"],
        },
        {
            id: "uplink_control",
            permission: "allow",
            flows: ["ingress", "egress"],
            messages: ["put", "delete", "declare_subscriber"],
            key_exprs: ["fleet/*/pub/agent/control/**", "**/fleet/*/pub/agent/control/**"],
        },
        {
            id: "uplink_egress_publish",
            permission: "allow",
            flows: ["egress"],
            messages: ["put", "delete"],
            key_exprs: [
                "fleet/*/sys/telemetry/**", "**/fleet/*/sys/telemetry/**",
                "fleet/*/ctx/**", "**/fleet/*/ctx/**",
                "fleet/*/pub/log", "fleet/*/pub/log/**",
                "**/fleet/*/pub/log", "**/fleet/*/pub/log/**",
                "fleet/*/pub/cloud/**", "**/fleet/*/pub/cloud/**",
            ],
        },
        {
            id: "uplink_egress_subscribe",
            permission: "allow",
            flows: ["egress"],
            messages: ["declare_subscriber"],
            key_exprs: ["fleet/*/pub/cloud/**", "**/fleet/*/pub/cloud/**"],
        },
        {
            id: "uplink_ingress_observability",
            permission: "allow",
            flows: ["ingress"],
            messages: ["declare_subscriber"],
            key_exprs: [
                "fleet/*/sys/telemetry/**", "**/fleet/*/sys/telemetry/**",
                "fleet/*/ctx/**", "**/fleet/*/ctx/**",
                "fleet/*/pub/log", "fleet/*/pub/log/**",
                "**/fleet/*/pub/log", "**/fleet/*/pub/log/**",
                "fleet/*/pub/cloud/**", "**/fleet/*/pub/cloud/**",
            ],
        },
        {
            id: "uplink_ingress_topics_down",
            permission: "allow",
            flows: ["ingress"],
            messages: ["put", "delete"],
            key_exprs: ["fleet/*/pub/cloud/**", "**/fleet/*/pub/cloud/**"],
        },
        {
            id: "uplink_boundary",
            permission: "allow",
            flows: ["ingress", "egress"],
            messages: [
                "declare_queryable", "query", "reply", "put", "delete", "declare_subscriber",
                "liveliness_token", "liveliness_query", "declare_liveliness_subscriber",
            ],
            key_exprs: [
                "fleet/*/srv/cloud/**", "**/fleet/*/srv/cloud/**",
                "fleet/*/act/*/cloud/**", "**/fleet/*/act/*/cloud/**",
                "fleet/*/sys/alive/cloud/**", "**/fleet/*/sys/alive/cloud/**",
                "fleet/*/sys/owner/cloud/**", "**/fleet/*/sys/owner/cloud/**",
            ],
        },
        {
            id: "uplink_schema_ingress",
            permission: "allow",
            flows: ["ingress"],
            messages: ["query"],
            key_exprs: [
                "fleet/*/sys/schema/srv/cloud/**", "**/fleet/*/sys/schema/srv/cloud/**",
                "fleet/*/sys/schema/act/*/cloud/**", "**/fleet/*/sys/schema/act/*/cloud/**",
                "fleet/*/sys/schema/pub/cloud/**", "**/fleet/*/sys/schema/pub/cloud/**",
            ],
        },
        {
            id: "uplink_schema_egress",
            permission: "allow",
            flows: ["egress"],
            messages: ["reply"],
            key_exprs: [
                "fleet/*/sys/schema/srv/cloud/**", "**/fleet/*/sys/schema/srv/cloud/**",
                "fleet/*/sys/schema/act/*/cloud/**", "**/fleet/*/sys/schema/act/*/cloud/**",
                "fleet/*/sys/schema/pub/cloud/**", "**/fleet/*/sys/schema/pub/cloud/**",
            ],
        },
        {
            id: "deny_legacy",
            permission: "deny",
            flows: ["ingress", "egress"],
            messages: [
                "put", "delete", "declare_subscriber", "query", "reply", "declare_queryable",
                "liveliness_token", "liveliness_query", "declare_liveliness_subscriber",
            ],
            key_exprs: ["@legacy/**", "**/@legacy/**"],
        },
        {
            id: "deny_admin_sensitive",
            permission: "deny",
            flows: ["ingress", "egress"],
            messages: [
                "put", "delete", "declare_subscriber", "query", "reply",
                "liveliness_token", "liveliness_query", "declare_liveliness_subscriber",
            ],
            key_exprs: [
                "@/*/router/subscriber/**", "**/@/*/router/subscriber/**",
                "@/*/router/queryable/**", "**/@/*/router/queryable/**",
                "@/*/router/token/**", "**/@/*/router/token/**",
                "@/*/router/config/**", "**/@/*/router/config/**",
            ],
        },
        {
            id: "admin_declare",
            permission: "allow",
            flows: ["ingress", "egress"],
            messages: ["declare_queryable"],
            key_exprs: ["@/*/router/**", "**/@/*/router/**"],
        },
        {
            id: "admin_read",
            permission: "allow",
            flows: ["ingress", "egress"],
            messages: ["query", "reply"],
            key_exprs: [
                "@/*/router", "**/@/*/router",
                "@/*/router/linkstate/**", "**/@/*/router/linkstate/**",
                "@/*/router/metrics", "**/@/*/router/metrics",
            ],
        },
        {
            id: "allow_bridge",
            permission: "allow",
            flows: ["ingress", "egress"],
            messages: ["put", "delete", "declare_subscriber", "query", "reply", "declare_queryable"],
            key_exprs: ["http_bridge/**", "**/http_bridge/**"],
        },
    ],
    policies: [
        {
            id: "local_policy",
            rules: ["allow_fleet", "allow_bridge", "deny_legacy", "deny_admin_sensitive"],
            subjects: ["local_link"],
        },
        {
            id: "uplink_policy",
            rules: [
                "uplink_control", "uplink_egress_publish", "uplink_egress_subscribe",
                "uplink_ingress_observability", "uplink_ingress_topics_down", "uplink_boundary",
                "uplink_schema_ingress", "uplink_schema_egress", "allow_bridge", "deny_legacy",
                "deny_admin_sensitive", "admin_declare", "admin_read",
            ],
            subjects: ["uplink"],
        },
        {
            id: "operator_policy",
            rules: ["admin_declare", "admin_read", "deny_admin_sensitive"],
            subjects: ["operator"],
        },
    ],
}"#;

const SEVEN_INTERFACES: [&str; 7] = ["lo", "eth0", "wlan0", "wwan0", "usb0", "docker0", "tun0"];

const FLOWS: [InterceptorFlow; 2] = [InterceptorFlow::Ingress, InterceptorFlow::Egress];

const MESSAGES: [AclMessage; 9] = [
    AclMessage::Put,
    AclMessage::Delete,
    AclMessage::DeclareSubscriber,
    AclMessage::Query,
    AclMessage::DeclareQueryable,
    AclMessage::Reply,
    AclMessage::LivelinessToken,
    AclMessage::DeclareLivelinessSubscriber,
    AclMessage::LivelinessQuery,
];

fn acl_enforcer(access_control: &str) -> AclEnforcer {
    let mut config = Config::default();
    config
        .insert_json5("access_control", access_control)
        .unwrap();
    let mut policy_enforcer = PolicyEnforcer::new();
    policy_enforcer.init(config.access_control()).unwrap();
    AclEnforcer {
        enforcer: Arc::new(policy_enforcer),
    }
}

/// The attributes of a transport that select subjects.
#[derive(Clone, Debug)]
struct Link {
    username: Option<&'static str>,
    interfaces: Vec<&'static str>,
    cert_common_name: Option<&'static str>,
    protocol: InterceptorLink,
}

impl Link {
    /// The uplink of [`FLEET_SHAPED_ACL`]: a QUIC link, which reports every interface of the host
    /// when its socket is not bound to an address.
    fn uplink(interfaces: &[&'static str]) -> Self {
        Link {
            username: Some("device"),
            interfaces: interfaces.to_vec(),
            cert_common_name: None,
            protocol: InterceptorLink::Quic,
        }
    }

    /// The link to the device's own network of [`FLEET_SHAPED_ACL`].
    fn local() -> Self {
        Link {
            username: None,
            interfaces: vec!["eth0"],
            cert_common_name: None,
            protocol: InterceptorLink::Tcp,
        }
    }

    fn zid() -> ZenohId {
        ZenohId::from_str("a1").unwrap()
    }

    /// The attributes as `AclEnforcer::new_transport_unicast` prepares them.
    #[allow(clippy::type_complexity)]
    fn attributes(
        &self,
    ) -> (
        Option<Username>,
        Vec<Option<Interface>>,
        Vec<Option<CertCommonName>>,
        Vec<Option<InterceptorLink>>,
        ZenohId,
    ) {
        let mut interfaces = self
            .interfaces
            .iter()
            .map(|interface| Some(Interface(interface.to_string())))
            .collect::<Vec<_>>();
        if interfaces.is_empty() {
            interfaces.push(None);
        }
        (
            self.username.map(|username| Username(username.to_string())),
            interfaces,
            vec![self
                .cert_common_name
                .map(|name| CertCommonName(name.to_string()))],
            vec![Some(self.protocol.clone())],
            Self::zid(),
        )
    }
}

fn auth_subjects(acl: &AclEnforcer, link: &Link) -> Vec<AuthSubject> {
    let (username, interfaces, cert_common_names, link_protocols, zid) = link.attributes();
    acl.auth_subjects(username, interfaces, cert_common_names, link_protocols, zid)
}

/// The subjects of a link as they were collected before each subject was kept once: one entry
/// per subject and per combination of attributes that selects it, in no particular order.
fn reference_auth_subjects(acl: &AclEnforcer, link: &Link) -> Vec<AuthSubject> {
    let (username, interfaces, cert_common_names, link_protocols, zid) = link.attributes();
    let mut auth_subjects = HashSet::new();
    for ((((username, interface), cert_common_name), link_protocol), zid) in iter::once(username)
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
        for entry in acl.enforcer.subject_store.query(&query) {
            auth_subjects.insert(AuthSubject {
                id: entry.id,
                name: format!("{query}"),
            });
        }
    }
    auth_subjects.into_iter().collect()
}

/// The decision for one message kind on one key, as `AclActionMethods::action` takes it, kept
/// here so that the tests do not compare the code under test with itself.
fn reference_decision(
    policy_enforcer: &PolicyEnforcer,
    subjects: &[AuthSubject],
    flow: InterceptorFlow,
    message: AclMessage,
    key_expr: &keyexpr,
) -> Permission {
    let mut decision = policy_enforcer.default_permission;
    for subject in subjects {
        match policy_enforcer.policy_decision_point(subject.id, flow, message, key_expr) {
            Ok(Permission::Allow) => {
                decision = Permission::Allow;
                break;
            }
            Ok(Permission::Deny) => {
                decision = Permission::Deny;
                continue;
            }
            Err(_) => return Permission::Deny,
        }
    }
    decision
}

/// A small deterministic generator (splitmix64), so that a failure names a seed that reproduces.
struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Rng(seed)
    }

    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }

    fn pick<'a, T>(&mut self, items: &'a [T]) -> &'a T {
        &items[self.below(items.len())]
    }

    fn shuffled<T: Clone>(&mut self, items: &[T]) -> Vec<T> {
        let mut items = items.to_vec();
        for i in (1..items.len()).rev() {
            items.swap(i, self.below(i + 1));
        }
        items
    }

    /// A non-empty subset of `items`, in their order.
    fn some_of<'a, T>(&mut self, items: &'a [T]) -> Vec<&'a T> {
        let mut subset: Vec<&T> = items.iter().filter(|_| self.below(3) == 0).collect();
        if subset.is_empty() {
            subset.push(self.pick(items));
        }
        subset
    }
}

const GENERATED_INTERFACES: [&str; 4] = ["if0", "if1", "if2", "if3"];
const GENERATED_USERNAMES: [&str; 3] = ["u0", "u1", "u2"];
const GENERATED_PROTOCOLS: [(&str, InterceptorLink); 4] = [
    ("tcp", InterceptorLink::Tcp),
    ("quic", InterceptorLink::Quic),
    ("tls", InterceptorLink::Tls),
    ("udp", InterceptorLink::Udp),
];
const MESSAGE_NAMES: [&str; 9] = [
    "put",
    "delete",
    "declare_subscriber",
    "query",
    "declare_queryable",
    "reply",
    "liveliness_token",
    "declare_liveliness_subscriber",
    "liveliness_query",
];

fn quoted<T: std::fmt::Display>(items: impl IntoIterator<Item = T>) -> String {
    items
        .into_iter()
        .map(|item| format!("\"{item}\""))
        .join(", ")
}

/// A key expression of one to four chunks, with wildcards.
fn generated_pattern(rng: &mut Rng) -> String {
    let chunks = (0..1 + rng.below(4))
        .map(|_| *rng.pick(&["a", "b", "c", "*", "**"]))
        .join("/");
    OwnedKeyExpr::autocanonize(chunks).unwrap().to_string()
}

/// A key of one to five chunks, without wildcards.
fn generated_key(rng: &mut Rng) -> OwnedKeyExpr {
    let chunks = (0..1 + rng.below(5))
        .map(|_| *rng.pick(&["a", "b", "c", "d"]))
        .join("/");
    OwnedKeyExpr::new(chunks).unwrap()
}

/// An access control with either default permission, subjects selected by any combination of
/// interface, link protocol, user name and certificate name (or by nothing: such a subject
/// matches every link), and allow and deny rules over one or both flows.
fn generated_acl(rng: &mut Rng) -> String {
    let subjects = (0..1 + rng.below(4))
        .map(|id| {
            let mut properties = vec![format!("id: \"s{id}\"")];
            if rng.below(3) == 0 {
                let interfaces = rng.some_of(&GENERATED_INTERFACES[..3]);
                properties.push(format!("interfaces: [{}]", quoted(interfaces)));
            }
            if rng.below(3) == 0 {
                let protocols = rng.some_of(&GENERATED_PROTOCOLS[..3]);
                let names = protocols.into_iter().map(|(name, _)| name);
                properties.push(format!("link_protocols: [{}]", quoted(names)));
            }
            if rng.below(3) == 0 {
                let usernames = rng.some_of(&GENERATED_USERNAMES[..2]);
                properties.push(format!("usernames: [{}]", quoted(usernames)));
            }
            if rng.below(6) == 0 {
                properties.push("cert_common_names: [\"cn0\"]".to_string());
            }
            format!("{{ {} }}", properties.join(", "))
        })
        .collect::<Vec<_>>();
    let rules = (0..1 + rng.below(6))
        .map(|id| {
            let permission = *rng.pick(&["allow", "deny"]);
            let flows = *rng.pick(&["\"ingress\"", "\"egress\"", "\"ingress\", \"egress\""]);
            let messages = quoted(rng.some_of(&MESSAGE_NAMES));
            let key_exprs = quoted((0..1 + rng.below(3)).map(|_| generated_pattern(rng)));
            format!(
                "{{ id: \"r{id}\", permission: \"{permission}\", flows: [{flows}], \
                 messages: [{messages}], key_exprs: [{key_exprs}] }}"
            )
        })
        .collect::<Vec<_>>();
    let subject_ids = (0..subjects.len())
        .map(|id| format!("s{id}"))
        .collect::<Vec<_>>();
    let rule_ids = (0..rules.len())
        .map(|id| format!("r{id}"))
        .collect::<Vec<_>>();
    let policies = (0..1 + rng.below(4))
        .map(|_| {
            format!(
                "{{ rules: [{}], subjects: [{}] }}",
                quoted(rng.some_of(&rule_ids)),
                quoted(rng.some_of(&subject_ids))
            )
        })
        .collect::<Vec<_>>();
    format!(
        "{{ enabled: true, default_permission: \"{}\", subjects: [{}], rules: [{}], \
         policies: [{}] }}",
        rng.pick(&["allow", "deny"]),
        subjects.join(", "),
        rules.join(", "),
        policies.join(", ")
    )
}

/// A link with none to four interfaces, among them one that no generated subject names.
fn generated_link(rng: &mut Rng) -> Link {
    let interfaces = GENERATED_INTERFACES
        .into_iter()
        .filter(|_| rng.below(2) == 0)
        .collect();
    Link {
        username: (rng.below(4) != 0).then(|| *rng.pick(&GENERATED_USERNAMES)),
        interfaces,
        cert_common_name: (rng.below(4) == 0).then_some("cn0"),
        protocol: rng.pick(&GENERATED_PROTOCOLS).1.clone(),
    }
}

/// Keys of the kinds a device declares, most of them not allowed on the uplink of
/// [`FLEET_SHAPED_ACL`], with and without a namespace in front.
fn fleet_keys(count: usize) -> Vec<OwnedKeyExpr> {
    const KINDS: [&str; 16] = [
        "pub/motion/state",
        "pub/sensor/imu",
        "pub/agent/control/request",
        "pub/log",
        "pub/log/system",
        "pub/cloud/command",
        "srv/local/set_mode",
        "srv/cloud/credential/issue",
        "act/navigate/local/status",
        "act/upload/cloud/status",
        "sys/telemetry/latency",
        "sys/alive/cloud/node",
        "sys/alive/node",
        "sys/schema/srv/cloud/credential",
        "sys/schema/pub/motion/state",
        "ctx/posture",
    ];
    const OTHERS: [&str; 8] = [
        "@/a1/router",
        "@/a1/router/config/mode",
        "@/a1/router/subscriber/fleet/default/pub/log",
        "@/a1/router/linkstate/routers",
        "@legacy/0/node/state",
        "http_bridge/v1/status",
        "other/topic",
        "serial0001/@legacy/0/node/state",
    ];
    (0..count)
        .map(|i| {
            let key = if i % 12 == 11 {
                OTHERS[(i / 12) % OTHERS.len()].to_string()
            } else {
                let namespace = if i % 3 == 0 { "" } else { "serial0001/" };
                let kind = KINDS[i % KINDS.len()];
                format!("{namespace}fleet/group{}/{kind}/n{i}", i % 5)
            };
            OwnedKeyExpr::new(key).unwrap()
        })
        .collect()
}

fn ids(subjects: &[AuthSubject]) -> BTreeSet<usize> {
    subjects.iter().map(|subject| subject.id).collect()
}

/// Every decision taken from `subjects` equals the one taken from `reference`.
fn assert_same_decisions(
    acl: &AclEnforcer,
    subjects: &[AuthSubject],
    reference: &[AuthSubject],
    keys: &[OwnedKeyExpr],
    context: &dyn std::fmt::Debug,
) {
    for key in keys {
        for flow in FLOWS {
            for message in MESSAGES {
                assert_eq!(
                    reference_decision(&acl.enforcer, subjects, flow, message, key),
                    reference_decision(&acl.enforcer, reference, flow, message, key),
                    "{message:?} ({flow:?}) on {key} for {context:?}"
                );
            }
        }
    }
}

#[test]
fn link_with_several_interfaces_yields_each_subject_once() {
    let acl = acl_enforcer(FLEET_SHAPED_ACL);
    let keys = fleet_keys(240);

    let one = Link::uplink(&["wlan0"]);
    let seven = Link::uplink(&SEVEN_INTERFACES);
    let subjects_one = auth_subjects(&acl, &one);
    let subjects_seven = auth_subjects(&acl, &seven);
    let reference_seven = reference_auth_subjects(&acl, &seven);

    // The uplink subject is selected by the link protocol alone: one subject, whatever the number
    // of interfaces. Collected once per interface, it is seven entries with the same id.
    assert_eq!(subjects_one.len(), 1);
    assert_eq!(
        subjects_seven.len(),
        1,
        "a subject selected through each of seven interfaces is kept once: {subjects_seven:?}"
    );
    assert_eq!(ids(&subjects_seven), ids(&subjects_one));
    assert_eq!(reference_seven.len(), 7);
    assert_eq!(ids(&reference_seven), ids(&subjects_seven));
    assert_same_decisions(&acl, &subjects_seven, &subjects_one, &keys, &seven);
    assert_same_decisions(&acl, &subjects_seven, &reference_seven, &keys, &seven);

    // A subject selected by one of the interfaces is still selected, once, next to a subject
    // selected by every interface.
    let operator_on_three = Link {
        username: Some("operator"),
        interfaces: vec!["lo", "eth0", "wlan0"],
        cert_common_name: None,
        protocol: InterceptorLink::Tcp,
    };
    let subjects = auth_subjects(&acl, &operator_on_three);
    let reference = reference_auth_subjects(&acl, &operator_on_three);
    assert_eq!(subjects.len(), 2, "{subjects:?}");
    assert_eq!(reference.len(), 4, "{reference:?}");
    assert_eq!(ids(&subjects), ids(&reference));
    assert_same_decisions(&acl, &subjects, &reference, &keys, &operator_on_three);
    let local_only = auth_subjects(&acl, &Link::local());
    assert_eq!(local_only.len(), 1);
    assert!(ids(&subjects).is_superset(&ids(&local_only)));
}

#[test]
fn subjects_kept_once_decide_as_subjects_kept_per_combination() {
    for seed in 0..300 {
        let mut rng = Rng::new(seed);
        let access_control = generated_acl(&mut rng);
        let acl = acl_enforcer(&access_control);
        let keys = (0..12).map(|_| generated_key(&mut rng)).collect::<Vec<_>>();
        for _ in 0..6 {
            let link = generated_link(&mut rng);
            let subjects = auth_subjects(&acl, &link);
            let reference = reference_auth_subjects(&acl, &link);
            let context = (seed, &link, &access_control);
            assert_eq!(
                subjects.len(),
                ids(&subjects).len(),
                "each subject once for {context:?}"
            );
            assert_eq!(ids(&subjects), ids(&reference), "{context:?}");
            assert_same_decisions(&acl, &subjects, &reference, &keys, &context);
        }
    }
}

/// The messages the access control tells apart.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Shape {
    Put,
    Delete,
    Query,
    Reply,
    DeclareSubscriber,
    UndeclareSubscriber,
    DeclareQueryable,
    UndeclareQueryable,
    DeclareToken,
    UndeclareToken,
    /// An interest in the current liveliness tokens.
    LivelinessQuery,
    /// An interest in the future liveliness tokens.
    LivelinessSubscriber,
    /// An interest in the current and future liveliness tokens.
    LivelinessSubscriberWithHistory,
    /// The end of an interest in liveliness tokens.
    LivelinessSubscriberFinal,
    /// An interest in something else than liveliness tokens.
    OtherInterest,
    DeclareKeyExpr,
    UndeclareKeyExpr,
    DeclareFinal,
    ResponseFinal,
    Oam,
}

const SHAPES: [Shape; 20] = [
    Shape::Put,
    Shape::Delete,
    Shape::Query,
    Shape::Reply,
    Shape::DeclareSubscriber,
    Shape::UndeclareSubscriber,
    Shape::DeclareQueryable,
    Shape::UndeclareQueryable,
    Shape::DeclareToken,
    Shape::UndeclareToken,
    Shape::LivelinessQuery,
    Shape::LivelinessSubscriber,
    Shape::LivelinessSubscriberWithHistory,
    Shape::LivelinessSubscriberFinal,
    Shape::OtherInterest,
    Shape::DeclareKeyExpr,
    Shape::UndeclareKeyExpr,
    Shape::DeclareFinal,
    Shape::ResponseFinal,
    Shape::Oam,
];

impl Shape {
    fn message(self) -> NetworkMessage {
        fn declare(body: DeclareBody) -> NetworkBody {
            NetworkBody::Declare(Declare {
                body,
                ..Declare::rand()
            })
        }
        fn interest(mode: InterestMode, options: InterestOptions) -> NetworkBody {
            NetworkBody::Interest(Interest {
                mode,
                options,
                ..Interest::rand()
            })
        }
        let body = match self {
            Shape::Put => NetworkBody::Push(Push {
                payload: PushBody::Put(Put::rand()),
                ..Push::rand()
            }),
            Shape::Delete => NetworkBody::Push(Push {
                payload: PushBody::Del(Del::rand()),
                ..Push::rand()
            }),
            Shape::Query => NetworkBody::Request(Request {
                payload: RequestBody::Query(Query::rand()),
                ..Request::rand()
            }),
            Shape::Reply => NetworkBody::Response(Response::rand()),
            Shape::DeclareSubscriber => {
                declare(DeclareBody::DeclareSubscriber(DeclareSubscriber::rand()))
            }
            Shape::UndeclareSubscriber => {
                declare(DeclareBody::UndeclareSubscriber(UndeclareSubscriber::rand()))
            }
            Shape::DeclareQueryable => {
                declare(DeclareBody::DeclareQueryable(DeclareQueryable::rand()))
            }
            Shape::UndeclareQueryable => {
                declare(DeclareBody::UndeclareQueryable(UndeclareQueryable::rand()))
            }
            Shape::DeclareToken => declare(DeclareBody::DeclareToken(DeclareToken::rand())),
            Shape::UndeclareToken => declare(DeclareBody::UndeclareToken(UndeclareToken::rand())),
            Shape::LivelinessQuery => interest(InterestMode::Current, InterestOptions::TOKENS),
            Shape::LivelinessSubscriber => interest(InterestMode::Future, InterestOptions::TOKENS),
            Shape::LivelinessSubscriberWithHistory => {
                interest(InterestMode::CurrentFuture, InterestOptions::TOKENS)
            }
            Shape::LivelinessSubscriberFinal => {
                interest(InterestMode::Final, InterestOptions::TOKENS)
            }
            Shape::OtherInterest => {
                interest(InterestMode::CurrentFuture, InterestOptions::KEYEXPRS)
            }
            Shape::DeclareKeyExpr => declare(DeclareBody::DeclareKeyExpr(DeclareKeyExpr::rand())),
            Shape::UndeclareKeyExpr => {
                declare(DeclareBody::UndeclareKeyExpr(UndeclareKeyExpr::rand()))
            }
            Shape::DeclareFinal => declare(DeclareBody::DeclareFinal(DeclareFinal::rand())),
            Shape::ResponseFinal => NetworkBody::ResponseFinal(ResponseFinal::rand()),
            Shape::Oam => NetworkBody::OAM(Oam::rand()),
        };
        body.into()
    }

    /// The permission the access control needs for this message in `flow`, `None` for a message
    /// it lets through unchecked.
    fn permission(self, flow: InterceptorFlow) -> Option<AclMessage> {
        match self {
            Shape::Put => Some(AclMessage::Put),
            Shape::Delete => Some(AclMessage::Delete),
            Shape::Query => Some(AclMessage::Query),
            Shape::Reply => Some(AclMessage::Reply),
            Shape::DeclareSubscriber | Shape::UndeclareSubscriber => {
                Some(AclMessage::DeclareSubscriber)
            }
            Shape::DeclareQueryable | Shape::UndeclareQueryable => {
                Some(AclMessage::DeclareQueryable)
            }
            Shape::DeclareToken | Shape::UndeclareToken => Some(AclMessage::LivelinessToken),
            Shape::LivelinessQuery => Some(AclMessage::LivelinessQuery),
            Shape::LivelinessSubscriber | Shape::LivelinessSubscriberWithHistory => {
                Some(AclMessage::DeclareLivelinessSubscriber)
            }
            // The end of an interest is checked on its way out only.
            Shape::LivelinessSubscriberFinal => {
                (flow == InterceptorFlow::Egress).then_some(AclMessage::DeclareLivelinessSubscriber)
            }
            Shape::OtherInterest
            | Shape::DeclareKeyExpr
            | Shape::UndeclareKeyExpr
            | Shape::DeclareFinal
            | Shape::ResponseFinal
            | Shape::Oam => None,
        }
    }

    fn is_undeclaration(self) -> bool {
        matches!(
            self,
            Shape::UndeclareSubscriber | Shape::UndeclareQueryable | Shape::UndeclareToken
        )
    }
}

fn messages() -> Vec<(Shape, NetworkMessage)> {
    SHAPES
        .into_iter()
        .map(|shape| (shape, shape.message()))
        .collect()
}

/// The permissions of one key as they were decided before this change: all nine when the key was
/// declared, from the subjects kept once per combination of attributes.
struct ReferenceEntry([Permission; 9]);

impl ReferenceEntry {
    fn new(
        acl: &AclEnforcer,
        reference_subjects: &[AuthSubject],
        flow: InterceptorFlow,
        key_expr: &keyexpr,
    ) -> Self {
        ReferenceEntry(MESSAGES.map(|message| {
            reference_decision(&acl.enforcer, reference_subjects, flow, message, key_expr)
        }))
    }

    fn permission(&self, message: AclMessage) -> Permission {
        self.0[MESSAGES.iter().position(|m| *m == message).unwrap()]
    }
}

/// Whether the access control let a message through before this change: with the entry of the key
/// of the message, if the key had one, and with the key of the message, if it could be resolved.
fn reference_outcome(
    acl: &AclEnforcer,
    reference_subjects: &[AuthSubject],
    shape: Shape,
    flow: InterceptorFlow,
    key_expr: Option<&OwnedKeyExpr>,
    entry: Option<&ReferenceEntry>,
) -> bool {
    let Some(message) = shape.permission(flow) else {
        return true;
    };
    let decide = |key_expr: &OwnedKeyExpr| {
        reference_decision(&acl.enforcer, reference_subjects, flow, message, key_expr)
    };
    let permission = if flow == InterceptorFlow::Ingress && shape.is_undeclaration() {
        // An incoming undeclaration that names no key is left to the routing.
        match (entry, key_expr) {
            (Some(entry), _) => entry.permission(message),
            (None, Some(key_expr)) => decide(key_expr),
            (None, None) => Permission::Allow,
        }
    } else {
        match (key_expr, entry) {
            (None, _) => return false,
            (Some(_), Some(entry)) => entry.permission(message),
            (Some(key_expr), None) => decide(key_expr),
        }
    };
    permission == Permission::Allow
}

fn acl_context(
    acl: &AclEnforcer,
    subject: Vec<AuthSubject>,
    flow: InterceptorFlow,
) -> Arc<AclContext> {
    Arc::new(AclContext {
        policy_enforcer: acl.enforcer.clone(),
        subject,
        zid: ZenohIdProto::from(Link::zid()),
        flow,
    })
}

#[cfg(feature = "stats")]
fn drop_stats() -> zenoh_stats::DropStats {
    use zenoh_protocol::core::WhatAmI;

    let zid = ZenohIdProto::from(Link::zid());
    zenoh_stats::StatsRegistry::new(zid, WhatAmI::Router, "test")
        .unicast_transport_stats(zid, WhatAmI::Router, None)
        .drop_stats(zenoh_stats::ReasonLabel::AccessControl)
}

/// The interceptors of one flow of a face, chained as a face holds them.
fn chain(context: Arc<AclContext>) -> InterceptorsChain {
    let interceptor: Interceptor = match context.flow {
        InterceptorFlow::Ingress => Box::new(IngressAclEnforcer {
            context,
            unresolved: UnresolvedKeyLog::default(),
            #[cfg(feature = "stats")]
            stats: drop_stats(),
        }),
        InterceptorFlow::Egress => Box::new(EgressAclEnforcer {
            context,
            unresolved: UnresolvedKeyLog::default(),
            #[cfg(feature = "stats")]
            stats: drop_stats(),
        }),
    };
    InterceptorsChain::new(vec![interceptor], 0)
}

type Entry = Box<dyn Any + Send + Sync>;

/// What a face tells its interceptors about a message: the key expression the message resolves
/// to and the entry of that key expression, if the face holds one.
struct MessageContext<'a> {
    expr: Option<&'a str>,
    entry: Option<&'a Entry>,
}

impl InterceptorContext for MessageContext<'_> {
    fn face(&self) -> Option<Face> {
        None
    }

    fn full_expr(&self, _msg: &NetworkMessageMut) -> Option<&str> {
        self.expr
    }

    fn get_cache(&self, _msg: &NetworkMessageMut) -> Option<&Entry> {
        self.entry
    }
}

fn intercept(
    chain: &InterceptorsChain,
    message: &mut NetworkMessage,
    key_expr: Option<&OwnedKeyExpr>,
    entry: Option<&Entry>,
) -> bool {
    let mut context = MessageContext {
        expr: key_expr.map(|key_expr| key_expr.as_str()),
        entry,
    };
    chain.intercept(&mut message.as_mut(), &mut context)
}

fn decisions(acl: &AclEnforcer) -> usize {
    acl.enforcer.decisions.load(Ordering::Relaxed)
}

/// For every key, flow and message, with and without an entry and with and without a key, the
/// access control lets through what it let through when all permissions were decided at the
/// declaration of the key.
fn assert_decides_as_reference(
    acl: &AclEnforcer,
    link: &Link,
    keys: &[OwnedKeyExpr],
    rng: &mut Rng,
    context: &dyn std::fmt::Debug,
) {
    let mut messages = messages();
    let reference_subjects = reference_auth_subjects(acl, link);
    for flow in FLOWS {
        let chain = chain(acl_context(acl, auth_subjects(acl, link), flow));
        for (index, key) in keys.iter().enumerate() {
            let reference = ReferenceEntry::new(acl, &reference_subjects, flow, key);
            let expect = |shape: Shape, key_expr: Option<&OwnedKeyExpr>, with_entry: bool| {
                reference_outcome(
                    acl,
                    &reference_subjects,
                    shape,
                    flow,
                    key_expr,
                    with_entry.then_some(&reference),
                )
            };
            let entry = chain.compute_keyexpr_cache(key).unwrap();
            // First use of every permission in an order that differs from key to key, then use
            // of the decided permissions.
            for round in ["first use", "second use"] {
                for message in rng.shuffled(&(0..messages.len()).collect::<Vec<_>>()) {
                    let (shape, message) = &mut messages[message];
                    assert_eq!(
                        intercept(&chain, message, Some(key), Some(&entry)),
                        expect(*shape, Some(key), true),
                        "{round} of {shape:?} ({flow:?}) on {key} for {context:?}"
                    );
                }
            }
            // A key without an entry: one with wildcards, or one the message completes with a
            // suffix.
            for (shape, message) in &mut messages {
                assert_eq!(
                    intercept(&chain, message, Some(key), None),
                    expect(*shape, Some(key), false),
                    "{shape:?} ({flow:?}) on {key} without an entry for {context:?}"
                );
            }
            // A message whose key cannot be resolved, with a new entry and without one.
            let entry = chain.compute_keyexpr_cache(key).unwrap();
            for (shape, message) in &mut messages {
                assert_eq!(
                    intercept(&chain, message, None, Some(&entry)),
                    expect(*shape, None, true),
                    "{shape:?} ({flow:?}) without a key, entry of {key}, for {context:?}"
                );
                assert_eq!(
                    intercept(&chain, message, None, None),
                    expect(*shape, None, false),
                    "{shape:?} ({flow:?}) without a key or an entry for {context:?}"
                );
            }
            // A message that resolves to another key than the one of the entry it comes with
            // (the two are looked up one after the other, and an id can be given to another key
            // in between): the entry decided before this change, and still does, so that it never
            // keeps a permission of another key.
            let other = &keys[(index + 1) % keys.len()];
            let entry = chain.compute_keyexpr_cache(key).unwrap();
            for (shape, message) in &mut messages {
                assert_eq!(
                    intercept(&chain, message, Some(other), Some(&entry)),
                    expect(*shape, Some(other), true),
                    "{shape:?} ({flow:?}) on {other} with the entry of {key} for {context:?}"
                );
            }
            for (shape, message) in &mut messages {
                assert_eq!(
                    intercept(&chain, message, Some(key), Some(&entry)),
                    expect(*shape, Some(key), true),
                    "{shape:?} ({flow:?}) on {key} after a message on {other} for {context:?}"
                );
            }
        }
    }
}

#[test]
fn permissions_decided_on_first_use_equal_permissions_decided_at_declaration_fleet_shaped() {
    let acl = acl_enforcer(FLEET_SHAPED_ACL);
    let mut rng = Rng::new(0);
    let mut keys = fleet_keys(180);
    keys.extend(
        [
            "fleet/**",
            "fleet/*/pub/cloud/**",
            "**",
            "*/fleet/group1/**",
        ]
        .map(|key| OwnedKeyExpr::new(key).unwrap()),
    );
    let links = [
        Link::uplink(&["wlan0"]),
        Link::uplink(&SEVEN_INTERFACES),
        Link::local(),
        Link {
            username: Some("operator"),
            interfaces: vec!["lo", "eth0", "wlan0"],
            cert_common_name: None,
            protocol: InterceptorLink::Tcp,
        },
        // A link no subject matches: the default permission applies.
        Link {
            username: None,
            interfaces: vec![],
            cert_common_name: None,
            protocol: InterceptorLink::Ws,
        },
    ];
    for link in links {
        assert_decides_as_reference(&acl, &link, &keys, &mut rng, &link);
    }
}

#[test]
fn permissions_decided_on_first_use_equal_permissions_decided_at_declaration_generated() {
    for seed in 0..120 {
        let mut rng = Rng::new(seed);
        let access_control = generated_acl(&mut rng);
        let acl = acl_enforcer(&access_control);
        let mut keys = (0..6).map(|_| generated_key(&mut rng)).collect::<Vec<_>>();
        keys.extend((0..2).map(|_| OwnedKeyExpr::new(generated_pattern(&mut rng)).unwrap()));
        for _ in 0..4 {
            let link = generated_link(&mut rng);
            let context = (seed, &link, &access_control);
            assert_decides_as_reference(&acl, &link, &keys, &mut rng, &context);
        }
    }
}

/// An entry decides from the enforcer that created it, whichever enforcer uses it: a face whose
/// interceptors are replaced can hand an entry of the new interceptors to a message that the
/// previous ones are still filtering.
#[test]
fn entry_decides_from_the_enforcer_that_created_it() {
    let acl = acl_enforcer(FLEET_SHAPED_ACL);
    let previous_link = Link::local();
    let link = Link::uplink(&SEVEN_INTERFACES);
    let reference_subjects = reference_auth_subjects(&acl, &link);
    let mut messages = messages();
    let mut differing = 0;
    for flow in FLOWS {
        let previous = chain(acl_context(&acl, auth_subjects(&acl, &previous_link), flow));
        let current = chain(acl_context(&acl, auth_subjects(&acl, &link), flow));
        for key in fleet_keys(120) {
            let reference = ReferenceEntry::new(&acl, &reference_subjects, flow, &key);
            let entry = current.compute_keyexpr_cache(&key).unwrap();
            let own_entry = previous.compute_keyexpr_cache(&key).unwrap();
            for (shape, message) in &mut messages {
                let expected = reference_outcome(
                    &acl,
                    &reference_subjects,
                    *shape,
                    flow,
                    Some(&key),
                    Some(&reference),
                );
                assert_eq!(
                    intercept(&previous, message, Some(&key), Some(&entry)),
                    expected,
                    "{shape:?} ({flow:?}) on {key}, entry of the uplink used by the local link"
                );
                assert_eq!(
                    intercept(&current, message, Some(&key), Some(&entry)),
                    expected,
                    "{shape:?} ({flow:?}) on {key}, entry of the uplink used by the uplink"
                );
                differing += (intercept(&previous, message, Some(&key), Some(&own_entry))
                    != expected) as u32;
            }
        }
    }
    assert!(
        differing > 100,
        "the two links should decide differently on many of the messages: {differing}"
    );
}

/// The purpose of deciding on first use: declaring keys to a new face, which happens while the
/// routing tables are write-locked, decides nothing, and a message decides the one permission it
/// needs, once.
#[test]
fn declaring_keys_decides_nothing_and_a_message_decides_what_it_needs() {
    let acl = acl_enforcer(FLEET_SHAPED_ACL);
    let link = Link::uplink(&SEVEN_INTERFACES);
    let subjects = auth_subjects(&acl, &link);
    assert_eq!(subjects.len(), 1);
    let keys = fleet_keys(1000);
    let mut messages = messages();
    for flow in FLOWS {
        let chain = chain(acl_context(&acl, subjects.clone(), flow));

        let before = decisions(&acl);
        let entries = keys
            .iter()
            .map(|key| chain.compute_keyexpr_cache(key).unwrap())
            .collect::<Vec<_>>();
        assert_eq!(
            decisions(&acl) - before,
            0,
            "decisions taken to create the entries of {} keys ({flow:?})",
            keys.len()
        );

        // A message decides its own permission on its own key, from the one subject of the link.
        let checked = messages
            .iter_mut()
            .filter(|(shape, _)| shape.permission(flow).is_some());
        let mut decided = HashSet::new();
        for (index, (shape, message)) in checked.enumerate() {
            let permission = shape.permission(flow).unwrap();
            for (key, entry) in [(&keys[0], &entries[0]), (&keys[index], &entries[index])] {
                let before = decisions(&acl);
                intercept(&chain, message, Some(key), Some(entry));
                assert_eq!(
                    decisions(&acl) - before,
                    decided.insert((key, permission)) as usize,
                    "decisions taken by {shape:?} ({flow:?}) on {key}"
                );
                let before = decisions(&acl);
                intercept(&chain, message, Some(key), Some(entry));
                assert_eq!(
                    decisions(&acl) - before,
                    0,
                    "decisions taken by a second {shape:?} ({flow:?}) on {key}"
                );
            }
        }
        // All nine permissions on the first key and one permission on each of the other keys.
        assert!(decided.len() >= 9 + 12, "{decided:?}");

        // A message the access control lets through unchecked decides nothing.
        let before = decisions(&acl);
        for (shape, message) in &mut messages {
            if shape.permission(flow).is_none() {
                assert!(intercept(
                    &chain,
                    message,
                    Some(&keys[1]),
                    Some(&entries[999])
                ));
            }
        }
        assert_eq!(decisions(&acl) - before, 0);
    }
}

/// The same purpose with real routers: a router that holds the subscriptions of a client is linked
/// to a second router, declares each subscription to it under its own expression id, which gives
/// each key an entry for both flows of the new face, and sends the declarations through the access
/// control. That takes one decision per declaration, not nineteen.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn linking_a_router_decides_one_permission_per_declaration() {
    const KEYS: usize = 200;
    const TIMEOUT: Duration = Duration::from_secs(60);

    fn config(mode: WhatAmI, connect: Option<&EndPoint>) -> Config {
        let mut config = Config::default();
        config.set_mode(Some(mode)).unwrap();
        config.scouting.multicast.set_enabled(Some(false)).unwrap();
        let listen = match mode {
            WhatAmI::Router => vec!["tcp/127.0.0.1:0".parse().unwrap()],
            _ => vec![],
        };
        config.listen.endpoints.set(listen).unwrap();
        let connect = connect
            .into_iter()
            .map(|endpoint| endpoint.clone().into())
            .collect();
        config.connect.endpoints.set(connect).unwrap();
        config
    }

    /// The number of decisions once no more are taken, i.e. once declarations have been handled.
    async fn settled(acl: &AclEnforcer) -> usize {
        let mut last = decisions(acl);
        let mut quiet = 0;
        while quiet < 5 {
            tokio::time::sleep(Duration::from_millis(200)).await;
            let now = decisions(acl);
            quiet = if now == last { quiet + 1 } else { 0 };
            last = now;
        }
        last
    }

    let acl = acl_enforcer(
        r#"{
            enabled: true,
            default_permission: "deny",
            subjects: [{ id: "any" }],
            rules: [{
                id: "allow_test",
                permission: "allow",
                flows: ["ingress", "egress"],
                messages: [
                    "put", "delete", "declare_subscriber", "query", "reply", "declare_queryable",
                    "liveliness_token", "liveliness_query", "declare_liveliness_subscriber",
                ],
                key_exprs: ["test/acl/**"],
            }],
            policies: [{ rules: ["allow_test"], subjects: ["any"] }],
        }"#,
    );
    // The router under test gets this access control for all its faces.
    let router_id = ZenohId::from_str("ac1ac1").unwrap();
    let enforcer = acl.enforcer.clone();
    interceptor_tests::ID_TO_INTERCEPTOR_FACTORIES
        .lock()
        .unwrap()
        .insert(
            router_id,
            Box::new(move || {
                let factory: InterceptorFactory = Box::new(AclEnforcer {
                    enforcer: enforcer.clone(),
                });
                vec![factory]
            }),
        );
    let mut router_config = config(WhatAmI::Router, None);
    router_config.set_id(Some(router_id)).unwrap();
    let router = timeout(TIMEOUT, open(router_config))
        .await
        .unwrap()
        .unwrap();
    let endpoint = router
        .info()
        .locators()
        .await
        .into_iter()
        .map(|locator| locator.to_endpoint())
        .find(|endpoint| endpoint.to_string().starts_with("tcp/"))
        .unwrap();

    let client = timeout(TIMEOUT, open(config(WhatAmI::Client, Some(&endpoint))))
        .await
        .unwrap()
        .unwrap();
    let mut subscribers = Vec::new();
    for key in 0..KEYS {
        let subscriber = client.declare_subscriber(format!("test/acl/key{key}"));
        subscribers.push(timeout(TIMEOUT, subscriber).await.unwrap().unwrap());
    }
    let before = settled(&acl).await;
    assert!(
        before >= KEYS,
        "the client's {KEYS} declarations went through the access control: {before} decisions"
    );

    let second_router = timeout(TIMEOUT, open(config(WhatAmI::Router, Some(&endpoint))))
        .await
        .unwrap()
        .unwrap();
    let decided = settled(&acl).await - before;
    assert!(
        decided >= KEYS,
        "the {KEYS} subscriptions were declared to the second router: {decided} decisions"
    );
    assert!(
        decided < 2 * KEYS,
        "decisions taken while linking a router that holds {KEYS} subscriptions: {decided}"
    );

    drop(subscribers);
    for session in [second_router, client, router] {
        timeout(TIMEOUT, session.close()).await.unwrap().unwrap();
    }
    interceptor_tests::ID_TO_INTERCEPTOR_FACTORIES
        .lock()
        .unwrap()
        .remove(&router_id);
}

/// Threads that use the same entries for the first time at the same time all get the permissions
/// decided at declaration, and no permission one of them decided is lost to another.
#[test]
fn concurrent_first_use_decides_alike_and_keeps_every_permission() {
    const THREADS: usize = 8;
    const ROUNDS: u64 = 100;

    let acl = acl_enforcer(FLEET_SHAPED_ACL);
    let link = Link::uplink(&SEVEN_INTERFACES);
    let subjects = auth_subjects(&acl, &link);
    let reference_subjects = reference_auth_subjects(&acl, &link);
    let keys = fleet_keys(32);
    for flow in FLOWS {
        let chain = chain(acl_context(&acl, subjects.clone(), flow));
        let expected = keys
            .iter()
            .map(|key| {
                let reference = ReferenceEntry::new(&acl, &reference_subjects, flow, key);
                SHAPES.map(|shape| {
                    reference_outcome(
                        &acl,
                        &reference_subjects,
                        shape,
                        flow,
                        Some(key),
                        Some(&reference),
                    )
                })
            })
            .collect::<Vec<_>>();
        let uses = (0..keys.len())
            .cartesian_product(0..SHAPES.len())
            .collect::<Vec<_>>();
        let checked = SHAPES
            .iter()
            .filter_map(|shape| shape.permission(flow))
            .unique()
            .count();
        assert_eq!(checked, 9);

        for round in 0..ROUNDS {
            // Each thread uses every permission of every key, so that the same permission is
            // decided by several threads at once; then each thread uses its own share of the
            // messages on every key, so that different permissions of the same entry are decided
            // at once and a permission one thread decides is not decided by another later on.
            for shared in [true, false] {
                let entries = keys
                    .iter()
                    .map(|key| chain.compute_keyexpr_cache(key).unwrap())
                    .collect::<Vec<_>>();
                let barrier = Barrier::new(THREADS);
                let before = decisions(&acl);
                std::thread::scope(|scope| {
                    for thread in 0..THREADS {
                        let (chain, keys, entries, expected, barrier, uses) =
                            (&chain, &keys, &entries, &expected, &barrier, &uses);
                        scope.spawn(move || {
                            let mut messages = messages();
                            let uses = if shared {
                                Rng::new(round * THREADS as u64 + thread as u64).shuffled(uses)
                            } else {
                                let own = |(_, index): &(usize, usize)| index % THREADS == thread;
                                uses.iter().copied().filter(own).collect()
                            };
                            barrier.wait();
                            for (key, index) in uses {
                                let (shape, message) = &mut messages[index];
                                assert_eq!(
                                    intercept(
                                        chain,
                                        message,
                                        Some(&keys[key]),
                                        Some(&entries[key])
                                    ),
                                    expected[key][index],
                                    "{shape:?} ({flow:?}) on {}",
                                    keys[key]
                                );
                            }
                        });
                    }
                });
                // Each permission of each key was decided at least once, and at most once by
                // each thread; the link has one subject.
                let decided = decisions(&acl) - before;
                assert!(
                    (keys.len() * checked..=keys.len() * checked * THREADS).contains(&decided),
                    "{decided} decisions in round {round} ({flow:?}, shared: {shared})"
                );
                // Every permission is kept: using all of them again decides nothing.
                let before = decisions(&acl);
                let mut messages = messages();
                for (key, shape) in &uses {
                    let (_, message) = &mut messages[*shape];
                    intercept(&chain, message, Some(&keys[*key]), Some(&entries[*key]));
                }
                assert_eq!(
                    decisions(&acl) - before,
                    0,
                    "permissions decided again after round {round} ({flow:?}, shared: {shared})"
                );
            }
        }
    }
}

/// Not a test: prints what the access control costs when a face is created for a link with one
/// and with seven interfaces while 1000 keys are declared to it, and what the first messages cost
/// afterwards. Run it optimised:
/// `cargo test --release -p zenoh --lib -- --ignored --nocapture access_control_cost`.
#[test]
#[ignore = "measurement, to be run with --release"]
fn access_control_cost_of_a_new_face_and_of_first_use() {
    fn median(mut samples: Vec<Duration>) -> Duration {
        samples.sort();
        samples[samples.len() / 2]
    }

    const KEYS: usize = 1000;
    const RUNS: usize = 21;
    /// One message for each of the nine permissions.
    const MEASURED: [Shape; 9] = [
        Shape::Put,
        Shape::Delete,
        Shape::Query,
        Shape::Reply,
        Shape::DeclareSubscriber,
        Shape::DeclareQueryable,
        Shape::DeclareToken,
        Shape::LivelinessQuery,
        Shape::LivelinessSubscriber,
    ];

    let acl = acl_enforcer(FLEET_SHAPED_ACL);
    let keys = fleet_keys(KEYS);
    println!(
        "entry: {} bytes inline + the key expression ({} bytes on average here) behind an Arc<str>",
        std::mem::size_of::<Cache>(),
        keys.iter().map(|key| key.len()).sum::<usize>() / KEYS
    );
    for interfaces in [&SEVEN_INTERFACES[..1], &SEVEN_INTERFACES[..]] {
        let link = Link::uplink(interfaces);
        let subjects = auth_subjects(&acl, &link);
        let chains = FLOWS.map(|flow| chain(acl_context(&acl, subjects.clone(), flow)));

        // What `FaceState::update_interceptors_caches` does for each key declared to the face.
        let mut create = Vec::new();
        let mut decided_at_creation = 0;
        // What the first message that needs a permission then costs, and the next one.
        let mut first_use = vec![Vec::new(); MEASURED.len()];
        let mut second_use = vec![Vec::new(); MEASURED.len()];
        for _ in 0..RUNS {
            let before = decisions(&acl);
            let start = Instant::now();
            let entries = chains
                .iter()
                .map(|chain| {
                    keys.iter()
                        .map(|key| chain.compute_keyexpr_cache(key).unwrap())
                        .collect::<Vec<_>>()
                })
                .collect::<Vec<_>>();
            create.push(start.elapsed());
            decided_at_creation = decisions(&acl) - before;

            for (index, shape) in MEASURED.into_iter().enumerate() {
                let mut message = shape.message();
                for uses in [&mut first_use, &mut second_use] {
                    let start = Instant::now();
                    for (chain, entries) in chains.iter().zip(&entries) {
                        for (key, entry) in keys.iter().zip(entries) {
                            std::hint::black_box(intercept(
                                chain,
                                &mut message,
                                Some(key),
                                Some(entry),
                            ));
                        }
                    }
                    uses[index].push(start.elapsed());
                }
            }
        }
        println!(
            "{} interface(s), {} subject(s), {KEYS} keys, both flows, median of {RUNS} runs:",
            interfaces.len(),
            subjects.len()
        );
        println!(
            "  creating the entries: {:?} ({decided_at_creation} decisions)",
            median(create)
        );
        let mut first_total = Duration::ZERO;
        for (index, shape) in MEASURED.into_iter().enumerate() {
            let (first, second) = (
                median(first_use[index].clone()),
                median(second_use[index].clone()),
            );
            first_total += first;
            println!(
                "  {shape:?}: first use {:?} per message, then {:?}",
                first / (2 * KEYS as u32),
                second / (2 * KEYS as u32)
            );
        }
        println!("  first use of all nine permissions on every key: {first_total:?}");
    }

    // The memory of an entry, over enough of them to read it from the resident set.
    #[cfg(target_os = "linux")]
    {
        fn resident_kb() -> usize {
            let status = std::fs::read_to_string("/proc/self/status").unwrap();
            let line = status.lines().find(|line| line.starts_with("VmRSS:"));
            line.and_then(|line| line.split_whitespace().nth(1))
                .and_then(|kb| kb.parse().ok())
                .unwrap()
        }

        const MANY: usize = 200_000;
        let keys = fleet_keys(MANY);
        let subjects = auth_subjects(&acl, &Link::uplink(&SEVEN_INTERFACES[..1]));
        let chains = FLOWS.map(|flow| chain(acl_context(&acl, subjects.clone(), flow)));
        let before = resident_kb();
        let entries = chains
            .iter()
            .map(|chain| {
                keys.iter()
                    .map(|key| chain.compute_keyexpr_cache(key).unwrap())
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();
        let after = resident_kb();
        println!(
            "resident memory per entry of one flow, the list of the chain around it included \
             ({} entries, keys of {} bytes on average): {} bytes",
            2 * MANY,
            keys.iter().map(|key| key.len()).sum::<usize>() / MANY,
            (after - before) * 1024 / (2 * MANY)
        );
        drop(entries);
    }
}

#[test]
fn unresolved_key_log_writes_at_most_one_line_per_period_with_the_counts_by_kind() {
    let log = UnresolvedKeyLog::default();
    let (push, declare) = (0, 5);
    let t0 = std::time::Instant::now();
    assert_eq!(log.due(t0, declare), Some([0; 7]));
    assert_eq!(log.due(t0 + std::time::Duration::from_secs(1), push), None);
    assert_eq!(
        log.due(t0 + std::time::Duration::from_secs(9), declare),
        None
    );
    assert_eq!(
        log.due(t0 + UnresolvedKeyLog::PERIOD, push),
        Some([1, 0, 0, 0, 0, 1, 0])
    );
    assert_eq!(log.due(t0 + UnresolvedKeyLog::PERIOD, declare), None);
    assert_eq!(UnresolvedKeyLog::KINDS[declare], "Declare");
}
