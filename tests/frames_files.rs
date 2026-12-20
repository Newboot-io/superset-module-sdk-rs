//! Frames in and out and files out, against the MQTT 5 broker stub over mutual TLS: frame inputs
//! are subscribed at QoS 0 and reach `on_frame`; frames go out at QoS 0 with their content type,
//! id and timestamp, at most two not yet written; files go out at QoS 1 with their content type
//! and user properties, and each receipt resolves to the broker's PUBACK.
mod support;

use std::sync::{Arc, Mutex};
use superset_module_sdk::{
    Error, FileOutcome, FileRefusal, Frame, ModuleClient, ModuleConfig, OutputFile, OutputFrame,
    Telemetry, MAX_FILES_IN_FLIGHT,
};
use support::{
    accept_with, connack_with_max_packet, decode_publish, decode_qos1_publish, puback,
    publish_with_properties, read_packet, subscribe_filters, wait_until, Pki, CONNACK, STEP,
};
use tokio::io::AsyncWriteExt;
use tokio::net::TcpListener;

const CAMERA: &str = "output/frames/tenant-a/node-a/camera-1";

async fn client_and_broker(pki: &Pki) -> (ModuleClient, TcpListener) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let mut config = pki.config_json(None, &[]);
    config["brokerUrl"] = format!("tcps://localhost:{port}").into();
    config["configuration"]["frameInputs"] = serde_json::json!([CAMERA]);
    let client =
        ModuleClient::new(ModuleConfig::from_slice(config.to_string().as_bytes()).unwrap());
    (client, listener)
}

#[tokio::test]
async fn frame_inputs_are_subscribed_at_qos_0_and_reach_on_frame() {
    let pki = Pki::new();
    let (client, listener) = client_and_broker(&pki).await;
    let frames: Arc<Mutex<Vec<Frame>>> = Arc::default();
    let seen = frames.clone();
    client.on_frame(move |frame| seen.lock().unwrap().push(frame.clone()));
    client.connect().await.unwrap();
    let (mut broker, subscribe) = accept_with(&pki.acceptor(), &listener, CONNACK).await;
    wait_until("ready", || client.is_connected()).await;

    let filters = subscribe_filters(&subscribe);
    assert!(
        filters.contains(&(CAMERA.into(), 0x28)),
        "QoS 0, retain as published, never sent retained: {filters:?}"
    );
    assert!(filters
        .iter()
        .all(|(filter, options)| filter == CAMERA || options & 0x03 == 1));

    let properties = [("frameId", "f-1"), ("timestamp", "1765584000000")];
    broker
        .write_all(&publish_with_properties(
            CAMERA,
            b"stored",
            true,
            Some("image/jpeg"),
            &properties,
        ))
        .await
        .unwrap();
    let twice = [("frameId", "f-0"), ("frameId", "f-1")];
    broker
        .write_all(&publish_with_properties(
            CAMERA,
            b"twice",
            false,
            Some("image/jpeg"),
            &twice,
        ))
        .await
        .unwrap();
    broker
        .write_all(&publish_with_properties(
            CAMERA,
            b"jpeg",
            false,
            Some("image/jpeg"),
            &properties,
        ))
        .await
        .unwrap();
    wait_until("one frame delivered", || !frames.lock().unwrap().is_empty()).await;

    let frames = frames.lock().unwrap().clone();
    assert_eq!(
        frames.len(),
        1,
        "the retained frame and the frame id given twice are dropped"
    );
    let frame = &frames[0];
    assert_eq!(frame.topic, CAMERA);
    assert_eq!(frame.module_id, "camera-1");
    assert_eq!(&frame.data[..], b"jpeg");
    assert_eq!(frame.content_type.as_deref(), Some("image/jpeg"));
    assert_eq!(frame.frame_id.as_deref(), Some("f-1"));
    assert_eq!(frame.timestamp, Some(1_765_584_000_000));
    client.close().await;
}

#[tokio::test]
async fn a_file_goes_out_at_qos_1_and_its_receipt_is_the_puback() {
    let pki = Pki::new();
    let (client, listener) = client_and_broker(&pki).await;
    let file = OutputFile::new(
        "camera-1/2026/12/13/09/c-1/image.jpg",
        &b"jpeg"[..],
        "image/jpeg",
    )
    .with_property("captureId", "c-1");
    assert!(
        client.send_file(file.clone()).unwrap().is_none(),
        "nothing queued while offline"
    );

    client.connect().await.unwrap();
    let (mut broker, _) = accept_with(&pki.acceptor(), &listener, CONNACK).await;
    wait_until("ready", || client.is_connected()).await;

    let accepted = client
        .send_file(file)
        .unwrap()
        .expect("handed to the client");
    let (header, body) = tokio::time::timeout(STEP, read_packet(&mut broker))
        .await
        .unwrap();
    let sent = decode_qos1_publish(header, &body);
    assert_eq!(sent.header, 0x32, "QoS 1, not retained");
    assert_eq!(
        sent.topic,
        "output/files/tenant-a/node-a/my-module/camera-1/2026/12/13/09/c-1/image.jpg"
    );
    assert_eq!(sent.content_type.as_deref(), Some("image/jpeg"));
    assert_eq!(
        sent.user_properties,
        [("captureId".to_owned(), "c-1".to_owned())]
    );
    assert_eq!(sent.payload, b"jpeg");
    broker.write_all(&puback(sent.pkid, 0x00)).await.unwrap();
    assert_eq!(accepted.await, FileOutcome::Accepted);

    let refused = client
        .send_file(OutputFile::new(
            "camera-1/x/image.png",
            &b"png"[..],
            "image/png",
        ))
        .unwrap()
        .expect("handed to the client");
    let (header, body) = tokio::time::timeout(STEP, read_packet(&mut broker))
        .await
        .unwrap();
    let sent = decode_qos1_publish(header, &body);
    broker.write_all(&puback(sent.pkid, 0x87)).await.unwrap();
    assert_eq!(
        refused.await,
        FileOutcome::Refused(FileRefusal::NotAuthorized)
    );
    client.close().await;
}

#[tokio::test]
async fn files_in_flight_are_bounded_until_the_broker_answers() {
    let pki = Pki::new();
    let (client, listener) = client_and_broker(&pki).await;
    client.connect().await.unwrap();
    let (mut broker, _) = accept_with(&pki.acceptor(), &listener, CONNACK).await;
    wait_until("ready", || client.is_connected()).await;
    let file = |n: usize| {
        OutputFile::new(
            format!("camera-1/{n}/image.jpg"),
            &b"jpeg"[..],
            "image/jpeg",
        )
    };

    let receipts: Vec<_> = (0..MAX_FILES_IN_FLIGHT)
        .map(|n| client.send_file(file(n)).unwrap().expect("a free slot"))
        .collect();
    assert!(
        client.send_file(file(99)).unwrap().is_none(),
        "every slot is taken"
    );

    let mut pkids = Vec::new();
    for _ in 0..MAX_FILES_IN_FLIGHT {
        let (header, body) = tokio::time::timeout(STEP, read_packet(&mut broker))
            .await
            .unwrap();
        pkids.push(decode_qos1_publish(header, &body).pkid);
    }
    for pkid in pkids.iter().rev() {
        broker.write_all(&puback(*pkid, 0x00)).await.unwrap();
    }
    for receipt in receipts {
        assert_eq!(receipt.await, FileOutcome::Accepted);
    }
    assert!(
        client.send_file(file(100)).unwrap().is_some(),
        "slots free again"
    );
    client.close().await;
}

#[tokio::test]
async fn a_file_larger_than_the_broker_announced_is_refused_before_sending() {
    let pki = Pki::new();
    let (client, listener) = client_and_broker(&pki).await;
    client.connect().await.unwrap();
    let (_broker, _) =
        accept_with(&pki.acceptor(), &listener, &connack_with_max_packet(1024)).await;
    wait_until("ready", || client.is_connected()).await;

    let large = OutputFile::new("camera-1/image.jpg", vec![0u8; 2048], "image/jpeg");
    assert!(matches!(client.send_file(large), Err(Error::File(_))));
    let small = OutputFile::new("camera-1/image.jpg", vec![0u8; 512], "image/jpeg");
    assert!(client.send_file(small).unwrap().is_some());
    client.close().await;
}

#[tokio::test]
async fn files_waiting_when_the_connection_drops_are_unacknowledged_on_reconnection() {
    let pki = Pki::new();
    let (client, listener) = client_and_broker(&pki).await;
    client.connect().await.unwrap();
    let acceptor = pki.acceptor();
    let (mut broker, _) = accept_with(&acceptor, &listener, CONNACK).await;
    wait_until("ready", || client.is_connected()).await;

    let receipts: Vec<_> = (0..MAX_FILES_IN_FLIGHT)
        .map(|n| {
            let file = OutputFile::new(
                format!("camera-1/{n}/image.jpg"),
                &b"jpeg"[..],
                "image/jpeg",
            );
            client.send_file(file).unwrap().expect("a free slot")
        })
        .collect();
    tokio::time::timeout(STEP, read_packet(&mut broker))
        .await
        .unwrap();
    drop(broker);
    wait_until("not ready", || !client.is_connected()).await;

    let (_broker, _) = tokio::time::timeout(
        superset_module_sdk::RECONNECT_AFTER + STEP,
        accept_with(&acceptor, &listener, CONNACK),
    )
    .await
    .expect("a second connection");
    for receipt in receipts {
        assert_eq!(
            tokio::time::timeout(STEP, receipt).await.unwrap(),
            FileOutcome::Unacknowledged
        );
    }
    wait_until("ready again", || client.is_connected()).await;
    let file = OutputFile::new("camera-1/again/image.jpg", &b"jpeg"[..], "image/jpeg");
    assert!(
        client.send_file(file).unwrap().is_some(),
        "every slot is free again"
    );
    client.close().await;
}

const OWN_FRAMES: &str = "output/frames/tenant-a/node-a/my-module";

fn enqueues(client: &ModuleClient, outcome: &str) -> String {
    let metrics = client.metrics();
    let prefix =
        format!("newboot_flow_operations_total{{operation=\"enqueue\",outcome=\"{outcome}\"}} ");
    metrics
        .lines()
        .find_map(|line| line.strip_prefix(&prefix))
        .unwrap_or("missing")
        .to_owned()
}

#[tokio::test]
async fn a_frame_goes_out_at_qos_0_on_the_module_frame_topic() {
    let pki = Pki::new();
    let (client, listener) = client_and_broker(&pki).await;
    let frame = OutputFrame::new(&b"jpeg"[..], "image/jpeg")
        .with_frame_id("7")
        .with_timestamp(1_765_584_000_000);
    assert!(
        !client.send_frame(frame.clone()).unwrap(),
        "nothing queued while offline"
    );

    client.connect().await.unwrap();
    let (mut broker, _) = accept_with(&pki.acceptor(), &listener, CONNACK).await;
    wait_until("ready", || client.is_connected()).await;

    assert!(client.send_frame(frame).unwrap());
    let (header, body) = tokio::time::timeout(STEP, read_packet(&mut broker))
        .await
        .unwrap();
    let sent = decode_publish(header, &body);
    assert_eq!(sent.header, 0x30, "QoS 0, not retained");
    assert_eq!(sent.topic, OWN_FRAMES);
    assert_eq!(sent.content_type.as_deref(), Some("image/jpeg"));
    assert_eq!(
        sent.user_properties,
        [
            ("frameId".to_owned(), "7".to_owned()),
            ("timestamp".to_owned(), "1765584000000".to_owned())
        ]
    );
    assert_eq!(sent.payload, b"jpeg");
    assert_eq!(enqueues(&client, "success"), "1");
    assert_eq!(enqueues(&client, "error"), "1");
    client.close().await;
}

#[tokio::test]
async fn frames_breaking_the_rules_are_refused_before_sending() {
    let pki = Pki::new();
    let (client, listener) = client_and_broker(&pki).await;
    client.connect().await.unwrap();
    let (_broker, _) =
        accept_with(&pki.acceptor(), &listener, &connack_with_max_packet(1024)).await;
    wait_until("ready", || client.is_connected()).await;

    for (frame, why) in [
        (
            OutputFrame::new(Vec::new(), "image/jpeg"),
            "frame data is empty",
        ),
        (
            OutputFrame::new(&b"x"[..], "jpeg"),
            "frame content type is not a type/subtype media type",
        ),
        (
            OutputFrame::new(&b"x"[..], "image/jpeg").with_frame_id("a/b"),
            "frame id is not valid",
        ),
        (
            OutputFrame::new(&b"x"[..], "image/jpeg").with_timestamp(1 << 53),
            "frame timestamp is not an integer from 0 to 2^53-1",
        ),
        (
            OutputFrame::new(vec![0u8; 2048], "image/jpeg"),
            "frame is larger than the broker accepts",
        ),
    ] {
        match client.send_frame(frame) {
            Err(Error::Frame(rule)) => assert_eq!(rule, why),
            other => panic!("{why}: {other:?}"),
        }
    }
    assert_eq!(enqueues(&client, "success"), "0");
    assert_eq!(enqueues(&client, "error"), "0");
    assert!(client
        .send_frame(OutputFrame::new(vec![0u8; 512], "image/jpeg"))
        .unwrap());
    client.close().await;
}

#[tokio::test]
async fn a_stalled_connection_never_piles_frames_up() {
    let pki = Pki::new();
    let (client, listener) = client_and_broker(&pki).await;
    client.connect().await.unwrap();
    let (mut broker, _) = accept_with(&pki.acceptor(), &listener, CONNACK).await;
    wait_until("ready", || client.is_connected()).await;

    // The broker stops reading: once the socket is full, nothing more is written. Without the
    // bound, the client's 64-request queue would take 64 of these 1 MiB frames.
    let frame = || OutputFrame::new(vec![0u8; 1024 * 1024], "image/jpeg");
    let mut handed = 0;
    for _ in 0..200 {
        handed += usize::from(client.send_frame(frame()).unwrap());
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(handed >= 1, "frames are sent");
    assert!(
        handed < 32,
        "frames are dropped once the connection stalls: {handed} handed"
    );

    let reader = tokio::spawn(async move {
        loop {
            read_packet(&mut broker).await;
        }
    });
    wait_until("frames are sent again once the broker reads", || {
        client.send_frame(frame()).unwrap()
    })
    .await;
    reader.abort();
    client.close().await;
}

#[tokio::test]
async fn frames_lost_with_a_dropped_connection_free_their_place() {
    let pki = Pki::new();
    let (client, listener) = client_and_broker(&pki).await;
    client.connect().await.unwrap();
    let (broker, _) = accept_with(&pki.acceptor(), &listener, CONNACK).await;
    wait_until("ready", || client.is_connected()).await;

    // Frames and readings queue behind a stalled broker, then the connection drops: the new
    // session never writes them, so they must not keep holding frame places.
    let frame = || OutputFrame::new(vec![0u8; 1024 * 1024], "image/jpeg");
    for _ in 0..100 {
        client.send_frame(frame()).unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    for _ in 0..3 {
        client.send_telemetry(Telemetry::new("v", 1.5)).unwrap();
    }
    drop(broker);
    wait_until("not ready", || !client.is_connected()).await;
    let (mut broker, _) = accept_with(&pki.acceptor(), &listener, CONNACK).await;
    wait_until("ready again", || client.is_connected()).await;

    let reader = tokio::spawn(async move {
        loop {
            read_packet(&mut broker).await;
        }
    });
    for n in 0..10 {
        wait_until(&format!("frame {n} is sent after the reconnect"), || {
            client.send_frame(frame()).unwrap()
        })
        .await;
    }
    reader.abort();
    client.close().await;
}
