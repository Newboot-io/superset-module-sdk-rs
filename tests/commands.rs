//! The module's own commands, against the MQTT 5 broker stub over mutual TLS: each gets its
//! handler's answer on its reply topic, and a command without a handler gets none.
mod support;

use serde_json::{json, Value};
use std::sync::mpsc;
use std::sync::{Arc, Mutex};
use superset_module_sdk::command::MAX_REPLY_BYTES;
use superset_module_sdk::telemetry::now_ms;
use superset_module_sdk::{CommandError, ModuleClient, ModuleConfig, MAX_COMMANDS_IN_FLIGHT};
use support::{accept_and_subscribe, publish, read_packet, varint, wait_until, Pki, STEP};
use tokio::io::AsyncWriteExt;
use tokio::net::{TcpListener, TcpStream};
use tokio_rustls::server::TlsStream;

const PUBLISH: u8 = 3;

struct Broker {
    client: ModuleClient,
    stream: TlsStream<TcpStream>,
}

impl Broker {
    async fn with(register: impl FnOnce(&ModuleClient)) -> Self {
        let pki = Pki::new();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let mut config = pki.config_json(None, &[]);
        config["brokerUrl"] = format!("tcps://localhost:{port}").into();
        let config = ModuleConfig::from_slice(config.to_string().as_bytes()).unwrap();
        let client = ModuleClient::new(config);
        register(&client);
        client.connect().await.unwrap();
        let stream = accept_and_subscribe(&pki.acceptor(), &listener).await;
        wait_until("ready", || client.is_connected()).await;
        Self { client, stream }
    }

    async fn ask(&mut self, name: &str, id: &str, payload: Value) {
        let target = self.client.target();
        let now = now_ms();
        let command = json!({
            "command": name, "correlationId": id, "delivery": "unicast",
            "expiresAtUnixMs": now + 20_000, "issuedAtUnixMs": now, "payload": payload,
            "replyTopic": target.reply_topic(id), "target": target.scope(),
        });
        let topic = format!("{}/unicast/{name}", target.command_topic());
        let packet = publish(&topic, command.to_string().as_bytes(), false);
        self.stream.write_all(&packet).await.unwrap();
    }

    async fn answer(&mut self) -> Value {
        let next = async {
            loop {
                let (kind, body) = read_packet(&mut self.stream).await;
                if kind >> 4 == PUBLISH {
                    return body;
                }
            }
        };
        let body = tokio::time::timeout(STEP, next).await.unwrap();
        let topic_end = 2 + usize::from(u16::from_be_bytes([body[0], body[1]]));
        let (properties, used) = varint(&body[topic_end..]);
        let answer: Value = serde_json::from_slice(&body[topic_end + used + properties..]).unwrap();
        let id = answer["correlationId"].as_str().unwrap();
        assert_eq!(
            std::str::from_utf8(&body[2..topic_end]).unwrap(),
            self.client.target().reply_topic(id)
        );
        assert_eq!(answer["target"], self.client.target().scope());
        answer
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn each_command_gets_the_answer_of_its_handler() {
    let seen: Arc<Mutex<Vec<(String, String, Value)>>> = Arc::default();
    let asked = seen.clone();
    let mut broker = Broker::with(move |client| {
        client
            .on_command("getStatus", move |command| {
                asked.lock().unwrap().push((
                    command.command.clone(),
                    command.correlation_id.clone(),
                    command.payload.clone(),
                ));
                Ok(json!({"state": "running"}))
            })
            .unwrap();
        client
            .on_command("offline", |_| Err(CommandError::new("camera_offline")))
            .unwrap();
        client.on_command("broken", |_| panic!("broken")).unwrap();
        client
            .on_command("big", |_| Ok(json!("x".repeat(MAX_REPLY_BYTES))))
            .unwrap();
    })
    .await;

    broker.ask("unknown", "u", json!({})).await;
    broker
        .ask("getStatus", "s-1", json!({"verbose": true}))
        .await;
    assert_eq!(broker.answer().await["result"], json!({"state": "running"}));
    for (name, error) in [
        ("offline", "camera_offline"),
        ("broken", "command_failed"),
        ("big", "result_too_large"),
    ] {
        broker.ask(name, name, Value::Null).await;
        let answer = broker.answer().await;
        assert_eq!(answer["correlationId"], name);
        assert_eq!(answer["error"], error);
    }
    assert_eq!(
        *seen.lock().unwrap(),
        [("getStatus".into(), "s-1".into(), json!({"verbose": true}))]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_command_past_the_bound_is_answered_busy_at_once() {
    let (release, held) = mpsc::channel::<()>();
    let held = Mutex::new(held);
    let mut broker = Broker::with(move |client| {
        client
            .on_command("slow", move |_| {
                let _ = held.lock().unwrap().recv();
                Ok(Value::Null)
            })
            .unwrap();
    })
    .await;

    for index in 0..MAX_COMMANDS_IN_FLIGHT {
        broker.ask("slow", &format!("s-{index}"), Value::Null).await;
    }
    broker.ask("slow", "one-more", Value::Null).await;
    let answer = broker.answer().await;
    assert_eq!(answer["correlationId"], "one-more");
    assert_eq!(answer["error"], "busy");

    for _ in 0..MAX_COMMANDS_IN_FLIGHT {
        release.send(()).unwrap();
    }
    for _ in 0..MAX_COMMANDS_IN_FLIGHT {
        assert_eq!(broker.answer().await["result"], json!({}));
    }
    release.send(()).unwrap();
    broker.ask("slow", "after", Value::Null).await;
    assert_eq!(broker.answer().await["correlationId"], "after");
}
