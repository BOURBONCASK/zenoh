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
    collections::{BTreeSet, HashSet},
    iter,
    str::FromStr,
    sync::Arc,
};

use itertools::Itertools;
use zenoh_config::{
    AclMessage, CertCommonName, Config, InterceptorFlow, InterceptorLink, Interface, Permission,
    Username, ZenohId,
};
use zenoh_keyexpr::{keyexpr, OwnedKeyExpr};

use super::{AclEnforcer, AuthSubject};
use crate::net::routing::interceptor::authorization::{PolicyEnforcer, SubjectQuery};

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
