//! Regression test: a queryable declaration that a transport's reader has taken
//! the callback for, and that it dispatches only after the transport was closed and routing was
//! told, must not leave a queryable on the router (or on a second router) for the face that is
//! gone.
//!
//! Router A listens on QUIC (one stream per priority) and TCP; router B is linked to A over TCP;
//! client C connects to A. A gate holds A's reader of C's queryable declaration after the reader
//! took the callback. A then closes its transport to C (an independent teardown) and C's session
//! is closed (a redial in between is closed with it). The gate opens and the reader dispatches.
//! Checks, after convergence: A and B hold no queryable on the key. The declaration is sent by
//! C's session, and also as a full key (scope 0) on C's transport, as a client that uses no
//! expression ids on a multistream link sends it. The same with C over TCP is the control.

use std::time::Duration;

use zenoh_core::{zread, ztimeout};
use zenoh_protocol::core::ZenohIdProto;
use zenoh_transport::unicast::test_helpers::gate_next_declare_queryable;

use crate::{net::runtime::Runtime, Config};

const TIMEOUT: Duration = Duration::from_secs(30);
const SLEEP: Duration = Duration::from_millis(20);
const KEY: &str = "late/ingress/k";

/// The server key, certificate and CA of `io/zenoh-transport/tests/unicast_transport.rs`, base64.
const SERVER_KEY_BASE64: &str = "LS0tLS1CRUdJTiBSU0EgUFJJVkFURSBLRVktLS0tLQpNSUlFcEFJQkFBS0NBUUVBbURDeVNxS0hQbUVaU2hESDNsZFBhVi9ac2g5K0hsSEZMazlIMTB2SlpqNVdmelZ1CjVwdVpROEd2QkZJT3RWcmwwTDlxTGtBNmJaaUhIWG0vOE9FVnZkMTM1Wk1wNE5WMjNmZFRzRUFTWGZ2R1ZRWTgKeSs0VWtaTjBEdzZzZndsUVZQeU5ScGx5czIrbkZzNnRYMDVEcDlWaXpWMzl0U09xZS9qZDZoeXp4U1VIcUZhdApSd1FSWEFJMDRDWjZja0RiMFJpdzdpMHl2anJGaEJvbTlsUEtxNElrWFpHZ1M1TVJsMHBSZ0FaVHFIRU1sdjh6Cm9YK0tjRzltZnlRSUh0cGtWdVNISHNRandWb3A3Zk1uVDdLQ1EzYlBJK2ZnTW1BZytoMUlSMTlEbTBKTSs5emwKdTM5ajBJYmt5dHJzeXN0R00rcFRSYmRwN3MybGd0T01DRnQwK3dJREFRQUJBb0lCQUROVFNPMnV2bG1sT1hnbgpES0RKWlRpdVlLYVh4RnJKVE94L1JFVXhnK3g5WFlKdExNZU05alZKbnBLZ2NlRnJsRkhBSERrWTVCdU44eE5YCnVnbXNmejZXOEJaMmVRc2dNb1JOSXVZdjFZSG9wVXlMVy9tU2cxRk5Iempzdy9QYjJrR3ZJcDRLcGdvcHYzb0wKbmFDa3JtQnRzSEorSGsvMmhVcGw5Y0U4aU13VldjVmV2THp5SGk5OGpOeTFJRGRJUGhSdGwwZGhNaXFDNU1Scgo0Z0xKNWdOa0xZWDd4ZjN0dzVIbWZrL2JWTlByb3FaWERJUVZJN3JGdkl0WDU4Nm52UTNMTlFrbVcvRDJTaFpmCjNGRXFNdTZFZEEyWWNjNFVaZ0FsUU5HVjBWQnJXV1ZYaXpPUSs5Z2pMbkJrM2tKanFmaWdDVTZORzk0YlRKK0gKMFlJaHNHRUNnWUVBd2RTU3l1TVNPWGd6WlE3VnYrR3NObi83aXZpL0g4ZWIvbER6a3NxUy9Kcm9BMmNpQW1IRwoyT0YzMGVVSktSZytTVHFCVHBPZlhnUzRRVWE4UUxTd0JTbndjdzY1Nzl4OWJZR1VocUQyWXBhdzl1Q25PdWtBCkN3d2dnWjljRG1GMHRiNXJZanFrVzNiRlBxa0NuVEdiMHlsTUZhWVJoUkRVMjBpRzV0OFBRY2tDZ1lFQXlRRU0KS0sxOEZMUVVLaXZHclFnUDVJYjZJQzNteXpsSEd4RHpmb2JYR3BhUW50Rm5IWTdDeHAvNkJCdG1BU3p0OUp4dQpldG5yZXZtenJiS3FzTFRKU2czaXZiaXEwWVRMQUoxRnNackNwNzFkeDQ5WVIvNW85UUZpcTBuUW9LbndVVmViCi9ockRqTUFva05rakZMNXZvdVhPNzExR1NTNll5TTRXekFLWkFxTUNnWUVBaHFHeGFHMDZqbUo0U0Z4NmliSWwKblNGZVJoUXJKTmJQK21DZUhycklSOThOQXJnUy9sYU4rTHo3TGZhSlcxcjBnSWE3cENtVGk0bDV0aFY4MHZEdQpSbGZ3Sk9yNHFhdWNENER1K21nNVd4ZFNTZGlYTDZzQmxhclJ0VmRNYU15MmRUcVRlZ0pEZ1NoSkx4SFR0LzNxClAweXpCV0o1VHRUM0ZHMFhEcXVtL0VrQ2dZQVlOSHdXV2UzYlFHUTlQOUJJL2ZPTC9ZVVpZdTJzQTFYQXVLWFoKMHJzTWhKMGR3dkc3NlhrakdoaXRiZTgyclFacXNudkxaM3FuOEhIbXRPRkJMa1FmR3RUM0s4bkdPVXVJNDJlRgpIN0haS1VDbHkybENJaXpaZERWQmt6NEFXdmFKbFJjLzNsRTJIZDNFczZFNTJrVHZST1ZLaGR6MDZ4dVM4dDVqCjZ0d3FLUUtCZ1FDMDFBZWlXTDZSem8reVpOelZnYnBlZURvZ2FaejVkdG1VUkRnQ1lIOHlGWDVlb0NLTEhmbkkKMm5ESW9xcGFIWTBMdVgrZGludUgralA0dGx5bmRiYzJtdVhuSGQ5cjBhdHl0eEE2OWF5M3NTQTVXRnRmaTRlZgpFU0VsR082cVhFQTgyMVJwUXArMit1aEw5MCtpQzI5NGNQcWxTNUxEbXZUTXlwVkRIenJ4UFE9PQotLS0tLUVORCBSU0EgUFJJVkFURSBLRVktLS0tLQ==";
const SERVER_CERT_BASE64: &str = "LS0tLS1CRUdJTiBDRVJUSUZJQ0FURS0tLS0tCk1JSURMakNDQWhhZ0F3SUJBZ0lJVzFtQXRKV0pBSll3RFFZSktvWklodmNOQVFFTEJRQXdJREVlTUJ3R0ExVUUKQXhNVmJXbHVhV05oSUhKdmIzUWdZMkVnTkdSall6Sm1NQ0FYRFRJek1ETXdOakUyTkRFd05sb1lEekl4TWpNdwpNekEyTVRZME1UQTJXakFVTVJJd0VBWURWUVFERXdsc2IyTmhiR2h2YzNRd2dnRWlNQTBHQ1NxR1NJYjNEUUVCCkFRVUFBNElCRHdBd2dnRUtBb0lCQVFDWU1MSktvb2MrWVJsS0VNZmVWMDlwWDlteUgzNGVVY1V1VDBmWFM4bG0KUGxaL05XN21tNWxEd2E4RVVnNjFXdVhRdjJvdVFEcHRtSWNkZWIvdzRSVzkzWGZsa3luZzFYYmQ5MU93UUJKZAorOFpWQmp6TDdoU1JrM1FQRHF4L0NWQlUvSTFHbVhLemI2Y1d6cTFmVGtPbjFXTE5YZjIxSTZwNytOM3FITFBGCkpRZW9WcTFIQkJGY0FqVGdKbnB5UU52UkdMRHVMVEsrT3NXRUdpYjJVOHFyZ2lSZGthQkxreEdYU2xHQUJsT28KY1F5Vy96T2hmNHB3YjJaL0pBZ2UybVJXNUljZXhDUEJXaW50OHlkUHNvSkRkczhqNStBeVlDRDZIVWhIWDBPYgpRa3o3M09XN2YyUFFodVRLMnV6S3kwWXo2bE5GdDJudXphV0MwNHdJVzNUN0FnTUJBQUdqZGpCME1BNEdBMVVkCkR3RUIvd1FFQXdJRm9EQWRCZ05WSFNVRUZqQVVCZ2dyQmdFRkJRY0RBUVlJS3dZQkJRVUhBd0l3REFZRFZSMFQKQVFIL0JBSXdBREFmQmdOVkhTTUVHREFXZ0JUWDQ2K3ArUG8xbnBFNlFMUTdtTUkrODNzNnFEQVVCZ05WSFJFRQpEVEFMZ2dsc2IyTmhiR2h2YzNRd0RRWUpLb1pJaHZjTkFRRUxCUUFEZ2dFQkFBeHJtUVBHNTR5YktnTVZsaU44Ck1nNXBvdlNkUElWVm5sVS9IT1ZHOXl4ekFPYXYveFFQMDAzTTR3cXBhdFd4STh0UjFQY0x1WmYwRVBtY2RKZ2IKdFZsOW5aTVZadHZlUW5ZTWxVOFBwa0VWdTU2Vk00WnIzckg5bGlQUmxyMEpFQVhPRGRLdzc2a1dLem1kcVdaLwpyemh1cDNFazdpRVg2VDVqL2NQVXZUV3RNRDRWRUsySTdmZ29LU0hJWDhNSVZ6cU03Y3Vib0dXUHRTM2VSTlhsCk1ndmFoQTRUd0xFWFBFZStWMVdBcTZuU2I0ZzJxU1hXSURwSXN5L08xV0dTL3p6Um5Ldlh1OS85TmtYV3FaTWwKQzFMU3BpaVFVYVJTZ2xPdllmL1p4NnIrNEJPUzRPYWFBcndIa2VjWlFxQlNDY0JMRUF5Yi9GYWFYZEJvd0kwVQpQUTQ9Ci0tLS0tRU5EIENFUlRJRklDQVRFLS0tLS0=";
const SERVER_CA_BASE64: &str = "LS0tLS1CRUdJTiBDRVJUSUZJQ0FURS0tLS0tCk1JSURTekNDQWpPZ0F3SUJBZ0lJVGN3djFOMTBucUV3RFFZSktvWklodmNOQVFFTEJRQXdJREVlTUJ3R0ExVUUKQXhNVmJXbHVhV05oSUhKdmIzUWdZMkVnTkdSall6Sm1NQ0FYRFRJek1ETXdOakUyTkRFd05sb1lEekl4TWpNdwpNekEyTVRZME1UQTJXakFnTVI0d0hBWURWUVFERXhWdGFXNXBZMkVnY205dmRDQmpZU0EwWkdOak1tWXdnZ0VpCk1BMEdDU3FHU0liM0RRRUJBUVVBQTRJQkR3QXdnZ0VLQW9JQkFRQzJXVWdON05NbFhJa25ldzFjWGlUV0dtUzAKMVQxRWpjTk5EQXE3RHFaNy9aVlhyakQ0N3l4VHQ1RU9pT1hLL2NJTktOdzRacS9NS1F2cTlxdStPYXg0bHdpVgpIYTBpOFNoR0xTdVlJMUhCbFh1NE1tdmRHKzMvU2p3WW9Hc0dhU2hyMHkvUUd6RDNjRCtEUVpnL1JhYUlQSGxPCk1kbWlVWHhrTWN5NHFhMGhGSjFpbWxKZHEvNlRseDQ2WCswdlJDaDhua2Vrdk9aUit0N1o1VTRqbjRYRTU0S2wKMFBpd2N5WDh2ZkRaM2VwYS9GU0hadlZRaWVNL2c1WWg5T2pJS0NrZFdSZzd0RDBJRUdzYVcxMXRFUEo1U2lRcgptRHFkUm5lTXpaS3FZMHhDK1FxWFN2SWx6cE9qaXU4UFlReDd4dWdhVUZFL25wS1JRZHZoOG9qSEpNZE5BZ01CCkFBR2pnWVl3Z1lNd0RnWURWUjBQQVFIL0JBUURBZ0tFTUIwR0ExVWRKUVFXTUJRR0NDc0dBUVVGQndNQkJnZ3IKQmdFRkJRY0RBakFTQmdOVkhSTUJBZjhFQ0RBR0FRSC9BZ0VBTUIwR0ExVWREZ1FXQkJUWDQ2K3ArUG8xbnBFNgpRTFE3bU1JKzgzczZxREFmQmdOVkhTTUVHREFXZ0JUWDQ2K3ArUG8xbnBFNlFMUTdtTUkrODNzNnFEQU5CZ2txCmhraUc5dzBCQVFzRkFBT0NBUUVBYU4wSXZFQzY3N1BML0pYek1yWGN5QlY4OEl2aW1sWU4wekN0NDhHWWxobXgKdkwxWVVERkxKRUI3SitkeUVSR0U1TjZCS0tER2JsQzRXaVRGZ0RNTGNIRnNNR1JjMHY3ektQRjFQU0J3UllKaQp1YkFta3dkdW5HRzVwRFBVWXRURURQWE1sZ0NsWjBZeXFTRkpNT3FBNEl6UWc2ZXhWalh0VXhQcXp4Tmh5QzdTCnZsZ1V3UGJYNDZ1Tmk1ODFhOStMczJWM2ZnMFpuaGtUU2N0WVpIR1pOZWgwTnNmN0FtOHhkVURZRy9iWmNWZWYKamJROWdwQ2hvc2RqRjBCZ2JsbzdIU1VjdC8yVmErWWxZd1crV0ZqSlg4azRvTjZaVTVXNXhoZGZPOEN6bWd3awpVUzVrSi8rMU0wdVI4elVoWkhMNjFGYnNkUHhFaitmWUtySHY0d29vK0E9PQotLS0tLUVORCBDRVJUSUZJQ0FURS0tLS0t";

fn config(mode: &str, zid: &str) -> Config {
    let mut c = Config::default();
    c.insert_json5("mode", &format!(r#""{mode}""#)).unwrap();
    c.insert_json5("id", &format!(r#""{zid}""#)).unwrap();
    c.insert_json5("scouting/multicast/enabled", "false")
        .unwrap();
    c.insert_json5("scouting/gossip/enabled", "false").unwrap();
    c.insert_json5("listen/endpoints", "[]").unwrap();
    c.insert_json5(
        "transport/link/tls",
        &format!(
            r#"{{ root_ca_certificate_base64: "{SERVER_CA_BASE64}",
                 listen_private_key_base64: "{SERVER_KEY_BASE64}",
                 listen_certificate_base64: "{SERVER_CERT_BASE64}",
                 verify_name_on_connect: false }}"#
        ),
    )
    .unwrap();
    c
}

fn static_runtime(s: &crate::Session) -> Runtime {
    s.runtime().static_runtime().unwrap().clone()
}

/// The sources of the queryables on KEY known to a router (Debug of its sources), if any.
fn queryable_on_key(rt: &Runtime) -> Option<String> {
    let tables = zread!(rt.state.router.tables.tables);
    let found = tables
        .sourced_queryables()
        .into_iter()
        .find(|(res, _)| res.expr() == KEY)
        .map(|(_, src)| format!("{src:?}"));
    found
}

async fn wait_for<F: std::future::Future<Output = bool>>(what: &str, mut f: impl FnMut() -> F) {
    let deadline = tokio::time::Instant::now() + TIMEOUT;
    while !f().await {
        assert!(tokio::time::Instant::now() < deadline, "timed out: {what}");
        tokio::time::sleep(SLEEP).await;
    }
}

/// `literal`: C sends the declaration as a device-line leaf does on a multistream uplink (full key,
/// scope 0), as a raw message on its transport, instead of through its session.
async fn run(quic: bool, literal: bool, za: &str, zb: &str, zc: &str) {
    let mut ca = config("router", za);
    ca.insert_json5(
        "listen/endpoints",
        r#"["quic/127.0.0.1:0", "tcp/127.0.0.1:0"]"#,
    )
    .unwrap();
    let a = ztimeout!(crate::open(ca)).unwrap();
    let a_rt = static_runtime(&a);
    let a_zid: ZenohIdProto = za.parse().unwrap();
    let c_zid: ZenohIdProto = zc.parse().unwrap();
    let locators = a_rt.get_locators();
    let loc = |p: &str| {
        locators
            .iter()
            .find(|l| l.protocol().as_str() == p)
            .unwrap()
            .to_string()
    };
    let mut cb = config("router", zb);
    cb.insert_json5("connect/endpoints", &format!(r#"["{}"]"#, loc("tcp")))
        .unwrap();
    let b = ztimeout!(crate::open(cb)).unwrap();
    let b_rt = static_runtime(&b);
    let mut cc = config("client", zc);
    cc.insert_json5(
        "connect/retry",
        r#"{ period_init_ms: 30000, period_max_ms: 30000, period_increase_factor: 1 }"#,
    )
    .unwrap();
    let target = if quic { loc("quic") } else { loc("tcp") };
    cc.insert_json5("connect/endpoints", &format!(r#"["{target}"]"#))
        .unwrap();
    let c = ztimeout!(crate::open(cc)).unwrap();

    let m = a_rt.manager().clone();
    wait_for("A has C", || {
        let m = m.clone();
        async move { m.get_transport_unicast(&c_zid).await.is_some() }
    })
    .await;
    let t = m.get_transport_unicast(&c_zid).await.unwrap();
    println!(
        "LATE-INGRESS STEP quic={quic}: links {:?}",
        t.get_links()
            .unwrap()
            .iter()
            .map(|l| format!("{} prio={:?}", l.src.protocol(), l.priorities))
            .collect::<Vec<_>>()
    );
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(queryable_on_key(&a_rt).is_none() && queryable_on_key(&b_rt).is_none());

    // 1. C declares a queryable on KEY; A's reader takes the callback and is held at the gate
    let gate = gate_next_declare_queryable(a_zid);
    let _q = if literal {
        use zenoh_protocol::network::{
            declare::queryable::ext::QueryableInfoType, ext, Declare, DeclareBody,
            DeclareQueryable, NetworkBody, NetworkMessage,
        };
        let c_rt = static_runtime(&c);
        let to_a = ztimeout!(c_rt.manager().get_transport_unicast(&a_zid)).unwrap();
        let mut msg: NetworkMessage = NetworkBody::Declare(Declare {
            interest_id: None,
            ext_qos: ext::QoSType::DECLARE,
            ext_tstamp: None,
            ext_nodeid: ext::NodeIdType::DEFAULT,
            body: DeclareBody::DeclareQueryable(DeclareQueryable {
                id: 99,
                wire_expr: KEY.into(),
                ext_info: QueryableInfoType::DEFAULT,
            }),
        })
        .into();
        to_a.schedule(msg.as_mut()).unwrap();
        None
    } else {
        Some(ztimeout!(c.declare_queryable(KEY)).unwrap())
    };
    let deadline = tokio::time::Instant::now() + TIMEOUT;
    while gate.waiting() != 1 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the declaration never reached the gate"
        );
        tokio::time::sleep(SLEEP).await;
    }

    // 2. A closes its transport to C (independent teardown); C's session is closed (no redial)
    let closing = tokio::spawn(async move { t.close().await });
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while !closing.is_finished() && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(SLEEP).await;
    }
    let closed_before_release = closing.is_finished();
    ztimeout!(c.close()).unwrap();
    // C may have redialed in between: its new session is closed too, which withdraws whatever it
    // declared; only the held reader's dispatch can leave something behind.
    let redialed = m.get_transport_unicast(&c_zid).await.is_some();
    if closed_before_release {
        wait_for("A has no transport to C", || {
            let m = m.clone();
            async move { m.get_transport_unicast(&c_zid).await.is_none() }
        })
        .await;
    }

    // 3. the held reader dispatches the declaration
    gate.open();
    ztimeout!(closing).unwrap().unwrap();
    tokio::time::sleep(Duration::from_secs(2)).await;

    let on_a = queryable_on_key(&a_rt);
    let on_b = queryable_on_key(&b_rt);
    println!(
        "LATE-INGRESS RESULT quic={quic} literal={literal}: close returned before release={closed_before_release} \
         C redialed meanwhile={redialed} A holds KEY={on_a:?} B holds KEY={on_b:?}"
    );
    assert!(
        on_a.is_none() && on_b.is_none(),
        "quic={quic} literal={literal}: a queryable of a closed face remains: A {on_a:?}, B {on_b:?}"
    );
    ztimeout!(b.close()).unwrap();
    ztimeout!(a.close()).unwrap();
}

/// Faces of A with a queryable context on KEY: (face id, whether the face is still in A's tables).
fn face_qabls_on_key(rt: &Runtime) -> Vec<(String, bool)> {
    let tables = zread!(rt.state.router.tables.tables);
    let Some(res) = crate::net::routing::dispatcher::resource::Resource::get_resource(
        &tables.data.root_res,
        KEY,
    ) else {
        return vec![];
    };
    let found = res
        .face_ctxs
        .values()
        .filter(|ctx| ctx.qabl.is_some())
        .map(|ctx| {
            (
                format!("{}", ctx.face.id),
                tables.data.faces.contains_key(&ctx.face.id),
            )
        })
        .collect::<Vec<_>>();
    found
}

/// Two teardown paths on one transport while a reader holds a full-key declaration:
/// 1. A's reader of C's raw declaration (scope 0) is held after it took the callback;
/// 2. A removes the transport's only link (`close_link`): the link list is now empty and the
///    removal waits for the link to close;
/// 3. A independently closes the whole transport (`close`), which finds the empty list, notifies
///    the closure to routing and unregisters; it is joined;
/// 4. the reader is released; the removal is joined.
///
/// Checks after convergence, and continuously from the release: no queryable on KEY on A (no
/// face context, live or retired) and none on B.
async fn run_overlap(za: &str, zb: &str, zc: &str) {
    let mut ca = config("router", za);
    ca.insert_json5(
        "listen/endpoints",
        r#"["quic/127.0.0.1:0", "tcp/127.0.0.1:0"]"#,
    )
    .unwrap();
    let a = ztimeout!(crate::open(ca)).unwrap();
    let a_rt = static_runtime(&a);
    let a_zid: ZenohIdProto = za.parse().unwrap();
    let c_zid: ZenohIdProto = zc.parse().unwrap();
    let locators = a_rt.get_locators();
    let loc = |p: &str| {
        locators
            .iter()
            .find(|l| l.protocol().as_str() == p)
            .unwrap()
            .to_string()
    };
    let (quic, tcp) = (loc("quic"), loc("tcp"));
    let mut cb = config("router", zb);
    cb.insert_json5("connect/endpoints", &format!(r#"["{tcp}"]"#))
        .unwrap();
    let b = ztimeout!(crate::open(cb)).unwrap();
    let b_rt = static_runtime(&b);
    let mut cc = config("client", zc);
    cc.insert_json5(
        "connect/retry",
        r#"{ period_init_ms: 30000, period_max_ms: 30000, period_increase_factor: 1 }"#,
    )
    .unwrap();
    cc.insert_json5("connect/endpoints", &format!(r#"["{quic}"]"#))
        .unwrap();
    let c = ztimeout!(crate::open(cc)).unwrap();
    let m = a_rt.manager().clone();
    wait_for("A has C", || {
        let m = m.clone();
        async move { m.get_transport_unicast(&c_zid).await.is_some() }
    })
    .await;
    let t = m.get_transport_unicast(&c_zid).await.unwrap();
    let links = t.get_links().unwrap();
    assert_eq!(links.len(), 1, "one link to C");
    // QUIC negotiates one stream per priority by default.
    assert_eq!(links[0].src.protocol().as_str(), "quic", "the link to C");
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(queryable_on_key(&a_rt).is_none() && queryable_on_key(&b_rt).is_none());

    // 1. the raw full-key declaration; A's reader is held after it took the callback
    let gate = gate_next_declare_queryable(a_zid);
    {
        use zenoh_protocol::network::{
            declare::queryable::ext::QueryableInfoType, ext, Declare, DeclareBody,
            DeclareQueryable, NetworkBody, NetworkMessage,
        };
        let c_rt = static_runtime(&c);
        let to_a = ztimeout!(c_rt.manager().get_transport_unicast(&a_zid)).unwrap();
        let mut msg: NetworkMessage = NetworkBody::Declare(Declare {
            interest_id: None,
            ext_qos: ext::QoSType::DECLARE,
            ext_tstamp: None,
            ext_nodeid: ext::NodeIdType::DEFAULT,
            body: DeclareBody::DeclareQueryable(DeclareQueryable {
                id: 99,
                wire_expr: KEY.into(),
                ext_info: QueryableInfoType::DEFAULT,
            }),
        })
        .into();
        to_a.schedule(msg.as_mut()).unwrap();
    }
    wait_for("the declaration reaches the gate", || {
        let w = gate.waiting();
        async move { w == 1 }
    })
    .await;

    // 2. the removal of the only link; the list is empty while the reader is held
    let link = links.into_iter().next().unwrap();
    let removal = {
        let t = t.clone();
        tokio::spawn(async move { t.close_link(link).await })
    };
    let deadline = tokio::time::Instant::now() + TIMEOUT;
    let mut list_emptied_while_held = false;
    while tokio::time::Instant::now() < deadline {
        let empty = t.get_links().map(|l| l.is_empty()).unwrap_or(true);
        if empty {
            list_emptied_while_held = gate.waiting() == 1;
            break;
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    let removal_done_before_close = removal.is_finished();

    // 3. the independent close of the whole transport, joined
    let close_res = ztimeout!(t.close());
    wait_for("A has no transport to C", || {
        let m = m.clone();
        async move { m.get_transport_unicast(&c_zid).await.is_none() }
    })
    .await;
    let c_face_live = {
        let tables = zread!(a_rt.state.router.tables.tables);
        let live = tables.data.faces.values().any(|f| f.zid == c_zid);
        live
    };
    ztimeout!(c.close()).unwrap();
    let removal_done_before_release = removal.is_finished();

    // 4. release; watch A and B from the release on
    let watch = {
        let (a_rt, b_rt) = (a_rt.clone(), b_rt.clone());
        tokio::spawn(async move {
            let mut seen = (false, false);
            let end = tokio::time::Instant::now() + Duration::from_secs(3);
            while tokio::time::Instant::now() < end {
                seen.0 |= !face_qabls_on_key(&a_rt).is_empty() || queryable_on_key(&a_rt).is_some();
                seen.1 |= queryable_on_key(&b_rt).is_some();
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            seen
        })
    };
    gate.open();
    let removal_res = ztimeout!(removal).unwrap();
    let (seen_a, seen_b) = ztimeout!(watch).unwrap();
    let on_a = queryable_on_key(&a_rt);
    let faces_a = face_qabls_on_key(&a_rt);
    let on_b = queryable_on_key(&b_rt);
    println!(
        "LATE-INGRESS OVERLAP RESULT: list emptied while held={list_emptied_while_held} \
         removal done before close={removal_done_before_close} before release={removal_done_before_release} \
         close={close_res:?} C face live after close={c_face_live} removal={removal_res:?} | \
         after release: positive on A seen={seen_a} on B seen={seen_b}; \
         end: A sources={on_a:?} A face ctxs (id, live)={faces_a:?} B sources={on_b:?}"
    );
    assert!(
        list_emptied_while_held,
        "the schedule did not happen: the list was not empty while the reader was held"
    );
    assert!(
        !c_face_live,
        "A's face for C was not closed by the whole close"
    );
    assert!(
        !seen_a && !seen_b && on_a.is_none() && faces_a.is_empty() && on_b.is_none(),
        "a queryable of a retired face: seen on A {seen_a}, on B {seen_b}; A {on_a:?} {faces_a:?}; B {on_b:?}"
    );
    ztimeout!(b.close()).unwrap();
    ztimeout!(a.close()).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn late_literal_ingress_with_overlapping_teardowns_leaves_no_queryable() {
    crate::init_log_from_env_or("error");
    run_overlap("1a04", "1b04", "1c04").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn late_ingress_over_quic_streams_leaves_no_queryable() {
    crate::init_log_from_env_or("error");
    run(true, false, "1a01", "1b01", "1c01").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn control_late_ingress_over_tcp_leaves_no_queryable() {
    crate::init_log_from_env_or("error");
    run(false, false, "1a02", "1b02", "1c02").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn late_literal_ingress_over_quic_streams_leaves_no_queryable() {
    crate::init_log_from_env_or("error");
    run(true, true, "1a03", "1b03", "1c03").await;
}

const KEY2: &str = "late/propagation/k";

fn queryable_on(rt: &Runtime, key: &str) -> Option<String> {
    let tables = zread!(rt.state.router.tables.tables);
    let found = tables
        .sourced_queryables()
        .into_iter()
        .find(|(res, _)| res.expr() == key)
        .map(|(_, src)| format!("{src:?}"));
    found
}

/// The close of a face overtakes the propagation of a declaration that the face made just before:
/// C is on QUIC (its readers are not awaited by the link close without a drain). A registers C's
/// queryable declaration (full key) and is held after it released the control
/// lock, before it sends the declaration on: to client D, which has an interest in the key (a
/// querier with a matching listener). A router neighbour (B) is sent the declaration under the
/// control lock, not after it. A closes its transport to C meanwhile (C's session is closed too),
/// then the propagation is released. Checks, after convergence: neither A nor B holds a queryable
/// on the key, and D's querier matches none.
async fn run_propagation(za: &str, zb: &str, zc: &str) {
    use crate::net::routing::dispatcher::face::propagation_hold;
    let mut ca = config("router", za);
    ca.insert_json5(
        "listen/endpoints",
        r#"["quic/127.0.0.1:0", "tcp/127.0.0.1:0"]"#,
    )
    .unwrap();
    let a = ztimeout!(crate::open(ca)).unwrap();
    let a_rt = static_runtime(&a);
    let a_zid: ZenohIdProto = za.parse().unwrap();
    let c_zid: ZenohIdProto = zc.parse().unwrap();
    let locators = a_rt.get_locators();
    let loc = |p: &str| {
        locators
            .iter()
            .find(|l| l.protocol().as_str() == p)
            .unwrap()
            .to_string()
    };
    let mut cb = config("router", zb);
    cb.insert_json5("connect/endpoints", &format!(r#"["{}"]"#, loc("tcp")))
        .unwrap();
    let b = ztimeout!(crate::open(cb)).unwrap();
    let b_rt = static_runtime(&b);
    let mut cc = config("client", zc);
    cc.insert_json5(
        "connect/retry",
        r#"{ period_init_ms: 30000, period_max_ms: 30000, period_increase_factor: 1 }"#,
    )
    .unwrap();
    cc.insert_json5("connect/endpoints", &format!(r#"["{}"]"#, loc("quic")))
        .unwrap();
    let c = ztimeout!(crate::open(cc)).unwrap();
    // D: a client on A over TCP with a querier on KEY2 and a matching listener, i.e. an interest in
    // the queryables on KEY2; A sends D its declarations after releasing the control lock
    let mut cd = config("client", &format!("{}d", &zc[..zc.len() - 1]));
    cd.insert_json5("connect/endpoints", &format!(r#"["{}"]"#, loc("tcp")))
        .unwrap();
    let d = ztimeout!(crate::open(cd)).unwrap();
    let querier = ztimeout!(d.declare_querier(KEY2)).unwrap();
    let _matching = ztimeout!(querier.matching_listener()).unwrap();
    let m = a_rt.manager().clone();
    wait_for("A has C", || {
        let m = m.clone();
        async move { m.get_transport_unicast(&c_zid).await.is_some() }
    })
    .await;
    let t = m.get_transport_unicast(&c_zid).await.unwrap();
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(queryable_on(&a_rt, KEY2).is_none() && queryable_on(&b_rt, KEY2).is_none());

    // 1. C's declaration is registered on A; its propagation to B is held
    propagation_hold::arm(KEY2);
    {
        use zenoh_protocol::network::{
            declare::queryable::ext::QueryableInfoType, ext, Declare, DeclareBody,
            DeclareQueryable, NetworkBody, NetworkMessage,
        };
        let c_rt = static_runtime(&c);
        let to_a = ztimeout!(c_rt.manager().get_transport_unicast(&a_zid)).unwrap();
        let mut msg: NetworkMessage = NetworkBody::Declare(Declare {
            interest_id: None,
            ext_qos: ext::QoSType::DECLARE,
            ext_tstamp: None,
            ext_nodeid: ext::NodeIdType::DEFAULT,
            body: DeclareBody::DeclareQueryable(DeclareQueryable {
                id: 98,
                wire_expr: KEY2.into(),
                ext_info: QueryableInfoType::DEFAULT,
            }),
        })
        .into();
        to_a.schedule(msg.as_mut()).unwrap();
    }
    wait_for("the propagation is held", || {
        let w = propagation_hold::waiting();
        async move { w == 1 }
    })
    .await;
    let registered_on_a = queryable_on(&a_rt, KEY2).is_some();

    // 2. A closes its transport to C; C is closed
    let closing = tokio::spawn(async move { t.close().await });
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while !closing.is_finished() && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(SLEEP).await;
    }
    let closed_before_release = closing.is_finished();
    let on_b_before = queryable_on(&b_rt, KEY2);
    let d_before = ztimeout!(querier.matching_status()).unwrap().matching();

    // 3. the propagation goes on
    propagation_hold::open();
    ztimeout!(closing).unwrap().unwrap();
    ztimeout!(c.close()).unwrap();
    tokio::time::sleep(Duration::from_secs(3)).await;
    let on_a = queryable_on(&a_rt, KEY2);
    let on_b = queryable_on(&b_rt, KEY2);
    let d_matching = ztimeout!(querier.matching_status()).unwrap().matching();
    println!(
        "LATE-PROPAGATION RESULT: registered on A while held={registered_on_a} \
         close returned before release={closed_before_release} B before release={on_b_before:?} \
         D matching before release={d_before} | \
         end: A holds KEY2={on_a:?} B holds KEY2={on_b:?} D matching={d_matching}"
    );
    assert!(
        on_a.is_none() && on_b.is_none() && !d_matching,
        "a queryable of a closed face remains: A {on_a:?}, B {on_b:?}, D matching {d_matching}"
    );
    drop(querier);
    ztimeout!(d.close()).unwrap();
    ztimeout!(b.close()).unwrap();
    ztimeout!(a.close()).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn late_propagation_after_the_close_leaves_no_queryable() {
    crate::init_log_from_env_or("error");
    run_propagation("1a05", "1b05", "1c05").await;
}
