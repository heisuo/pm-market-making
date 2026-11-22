//! Best-effort PushPlus transport. No notification requests use the CLOB client.
use std::{
    collections::HashMap,
    env,
    io::{self, Write},
    sync::{Arc, Mutex},
    time::Duration,
};

use anyhow::{anyhow, ensure, Result};
use reqwest::{redirect::Policy, Client, StatusCode};
use serde::{Deserialize, Serialize};
use tokio::{sync::mpsc, task::JoinHandle, time};
use zeroize::Zeroizing;

const ENDPOINT: &str = "https://www.pushplus.plus/send";
const QUEUE_SIZE: usize = 64;
const FINISH_TIMEOUT: Duration = Duration::from_secs(3);

fn warn(error: impl std::fmt::Display) {
    let _ = writeln!(io::stderr().lock(), "warning: {error}");
}

struct Settings {
    token: Zeroizing<String>,
    channel: String,
}

impl Settings {
    fn from_env() -> Option<Self> {
        Self::read(|key| env::var(key).ok())
    }

    fn read(get: impl Fn(&str) -> Option<String>) -> Option<Self> {
        let token = Zeroizing::new(get("PUSHPLUS_TOKEN")?);
        if token.trim().is_empty() {
            return None;
        }
        let channel = get("PUSHPLUS_CHANNEL")
            .filter(|v| !v.trim().is_empty())
            .unwrap_or_else(|| "app".into());
        Some(Self { token, channel })
    }
}

struct PushPlus {
    client: Client,
    settings: Settings,
    #[cfg(test)]
    loopback: Option<String>,
}

#[derive(Serialize)]
struct Payload<'a> {
    token: &'a str,
    title: &'a str,
    content: &'a str,
    template: &'static str,
    channel: &'a str,
}

#[derive(Deserialize)]
struct Reply {
    code: i64,
}

impl PushPlus {
    fn builder() -> reqwest::ClientBuilder {
        Client::builder()
            .use_rustls_tls()
            .no_proxy()
            .redirect(Policy::none())
            .retry(reqwest::retry::never())
            .timeout(Duration::from_secs(5))
    }

    fn new(settings: Settings) -> Result<Self> {
        let client = Self::builder()
            .https_only(true)
            .build()
            .map_err(|_| anyhow!("could not initialize the PushPlus HTTPS client"))?;
        Ok(Self {
            client,
            settings,
            #[cfg(test)]
            loopback: None,
        })
    }

    async fn send(&self, title: &str, content: &str) -> Result<()> {
        #[cfg(not(test))]
        let url = ENDPOINT;
        #[cfg(test)]
        let url = self.loopback.as_deref().unwrap_or(ENDPOINT);
        let response = self
            .client
            .post(url)
            .json(&Payload {
                token: &self.settings.token,
                title,
                content,
                template: "markdown",
                channel: &self.settings.channel,
            })
            .send()
            .await
            .map_err(|_| anyhow!("PushPlus request failed or timed out"))?;
        ensure!(
            response.status() == StatusCode::OK,
            "PushPlus HTTP {}",
            response.status().as_u16()
        );
        let reply: Reply = response
            .json()
            .await
            .map_err(|_| anyhow!("invalid or unreadable PushPlus response"))?;
        ensure!(
            reply.code == 200,
            "PushPlus rejected the notification (code {})",
            reply.code
        );
        Ok(())
    }

    async fn deliver(&self, message: Message) {
        let send = self.send(&message.title, &message.content);
        let result = match message.deadline {
            Some(deadline) => time::timeout_at(deadline, send)
                .await
                .unwrap_or_else(|_| Err(anyhow!("PushPlus startup alert timed out"))),
            None => send.await,
        };
        if let Err(err) = result {
            warn(err);
        }
    }
}

struct Message {
    title: String,
    content: String,
    deadline: Option<time::Instant>,
}

struct Worker {
    tx: mpsc::Sender<Message>,
    task: JoinHandle<()>,
    push: Arc<PushPlus>,
    sent_at: Mutex<HashMap<&'static str, time::Instant>>,
}

#[derive(Default)]
pub struct Notifier {
    worker: Option<Worker>,
}

impl Notifier {
    pub fn from_env() -> Self {
        Self::with_settings(Settings::from_env())
    }

    fn with_settings(settings: Option<Settings>) -> Self {
        let Some(settings) = settings else {
            return Self::default();
        };
        match PushPlus::new(settings) {
            Ok(push) => Self::start(push),
            Err(err) => {
                warn(err);
                Self::default()
            }
        }
    }

    fn start(push: PushPlus) -> Self {
        let push = Arc::new(push);
        let client = push.clone();
        let (tx, mut rx) = mpsc::channel(QUEUE_SIZE);
        let task = tokio::spawn(async move {
            while let Some(message) = rx.recv().await {
                client.deliver(message).await;
            }
        });
        Self {
            worker: Some(Worker {
                tx,
                task,
                push,
                sent_at: Mutex::default(),
            }),
        }
    }

    pub fn enabled(&self) -> bool {
        self.worker.is_some()
    }

    pub fn try_alert(
        &self,
        key: Option<&'static str>,
        cooldown_s: u64,
        title: String,
        content: String,
    ) {
        let Some(worker) = &self.worker else { return };
        let message = Message {
            title,
            content,
            deadline: None,
        };
        if let Some(key) = key.filter(|_| cooldown_s > 0) {
            let Ok(mut sent_at) = worker.sent_at.try_lock() else {
                return;
            };
            let now = time::Instant::now();
            if sent_at
                .get(key)
                .is_some_and(|at| now.duration_since(*at).as_secs() < cooldown_s)
            {
                return;
            }
            if worker.tx.try_send(message).is_ok() {
                sent_at.insert(key, now);
            }
        } else {
            let _ = worker.tx.try_send(message);
        }
    }

    /// Called before the engine starts processing feeds. Let cleanup proceed immediately.
    pub fn try_startup_failure(&self, title: String, content: String) {
        if let Some(worker) = &self.worker {
            let _ = worker.tx.try_send(Message {
                title,
                content,
                deadline: Some(time::Instant::now() + FINISH_TIMEOUT),
            });
        }
    }

    pub async fn finish(self, final_msg: Option<(String, String)>) {
        let Some(Worker {
            tx, mut task, push, ..
        }) = self.worker
        else {
            return;
        };
        drop(tx);
        // The final message bypasses the ordinary queue. Drain that queue concurrently
        // while giving the final request the full shutdown budget.
        let final_send = async {
            if let Some((title, content)) = final_msg {
                push.deliver(Message {
                    title,
                    content,
                    deadline: None,
                })
                .await;
            }
        };
        if time::timeout(FINISH_TIMEOUT, async {
            let (_, joined) = tokio::join!(final_send, &mut task);
            if joined.is_err() {
                warn("PushPlus worker exited unexpectedly");
            }
        })
        .await
        .is_err()
        {
            task.abort();
            warn("PushPlus shutdown flush timed out");
        }
    }
}

/// For the operator smoke test and a supervisor's OnFailure helper.
pub async fn send_once(title: &str, content: &str) -> Result<()> {
    let settings =
        Settings::from_env().ok_or_else(|| anyhow!("set PUSHPLUS_TOKEN to enable PushPlus"))?;
    PushPlus::new(settings)?.send(title, content).await
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use serde_json::{json, Value};
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::{TcpListener, TcpStream},
    };

    fn generated_token() -> String {
        use std::sync::atomic::{AtomicU64, Ordering};
        static SEQUENCE: AtomicU64 = AtomicU64::new(0);
        format!(
            "{:x}{:x}{:x}",
            std::process::id(),
            crate::unix_us(),
            SEQUENCE.fetch_add(1, Ordering::Relaxed)
        )
    }

    async fn fixture() -> (PushPlus, TcpListener) {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let settings =
            Settings::read(|key| (key == "PUSHPLUS_TOKEN").then(generated_token)).unwrap();
        let push = PushPlus {
            settings,
            client: PushPlus::builder().https_only(false).build().unwrap(),
            loopback: Some(format!("http://{}/send", listener.local_addr().unwrap())),
        };
        (push, listener)
    }

    async fn request(listener: &TcpListener) -> (TcpStream, Value) {
        time::timeout(Duration::from_secs(2), async {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut bytes = Vec::new();
            let mut buf = [0; 1024];
            let header_end = loop {
                let n = stream.read(&mut buf).await.unwrap();
                assert!(n > 0);
                bytes.extend_from_slice(&buf[..n]);
                if let Some(end) = bytes.windows(4).position(|w| w == b"\r\n\r\n") {
                    break end + 4;
                }
            };
            let headers = std::str::from_utf8(&bytes[..header_end]).unwrap();
            assert_eq!(headers.lines().next(), Some("POST /send HTTP/1.1"));
            let header = |name: &str| {
                headers
                    .lines()
                    .filter_map(|line| line.split_once(':'))
                    .find(|(k, _)| k.eq_ignore_ascii_case(name))
                    .map(|(_, v)| v.trim())
            };
            assert_eq!(header("content-type"), Some("application/json"));
            let len = header("content-length").unwrap().parse::<usize>().unwrap();
            while bytes.len() < header_end + len {
                let n = stream.read(&mut buf).await.unwrap();
                assert!(n > 0);
                bytes.extend_from_slice(&buf[..n]);
            }
            (
                stream,
                serde_json::from_slice(&bytes[header_end..header_end + len]).unwrap(),
            )
        })
        .await
        .expect("loopback request did not arrive")
    }

    async fn reply(mut stream: TcpStream, status: u16, extra_headers: &str, body: &str) {
        let wire = format!(
            "HTTP/1.1 {status} Fixture\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n{extra_headers}\r\n{body}",
            body.len(),
        );
        stream.write_all(wire.as_bytes()).await.unwrap();
    }

    pub(crate) async fn recording_notifier() -> (Notifier, TcpListener) {
        let (push, listener) = fixture().await;
        (Notifier::start(push), listener)
    }

    pub(crate) async fn accepted_message(listener: &TcpListener) -> (String, String) {
        let (stream, body) = request(listener).await;
        reply(stream, 200, "", r#"{"code":200}"#).await;
        (
            body["title"].as_str().unwrap().into(),
            body["content"].as_str().unwrap().into(),
        )
    }

    #[tokio::test]
    async fn missing_empty_or_blank_token_is_a_noop_without_worker_or_channel_lookup() {
        for token in [None, Some(""), Some(" \t ")] {
            let settings = Settings::read(|key| {
                assert_eq!(key, "PUSHPLUS_TOKEN");
                token.map(str::to_owned)
            });
            let notifier = Notifier::with_settings(settings);
            assert!(!notifier.enabled());
            notifier.try_alert(Some("R5"), 600, "ignored".into(), "ignored".into());
            notifier
                .finish(Some(("ignored".into(), "ignored".into())))
                .await;
        }
    }

    #[test]
    fn reads_channel_override_and_defaults_blank_to_app() {
        for (override_channel, expected) in [
            (Some("app"), "app"),
            (Some("mail"), "mail"),
            (None, "app"),
            (Some(""), "app"),
        ] {
            let settings = Settings::read(|key| match key {
                "PUSHPLUS_TOKEN" => Some(generated_token()),
                "PUSHPLUS_CHANNEL" => override_channel.map(str::to_owned),
                _ => None,
            })
            .unwrap();
            assert_eq!(settings.channel, expected);
        }
    }

    #[tokio::test]
    async fn sends_exact_markdown_json_over_http() {
        let (push, listener) = fixture().await;
        let title = "🟢【通知测试】";
        let content = "**状态**\n\n- 已接通";
        let peer = async {
            let (stream, mut body) = request(&listener).await;
            let token = body.as_object_mut().unwrap().remove("token").unwrap();
            assert!(token.as_str() == Some(push.settings.token.as_str()));
            assert_eq!(
                body,
                json!({"title": title, "content": content, "template": "markdown", "channel": "app"})
            );
            reply(stream, 200, "", r#"{"code":200,"msg":"ok"}"#).await;
        };
        let (result, ()) = tokio::join!(push.send(title, content), peer);
        result.unwrap();
    }

    #[tokio::test]
    async fn rejects_http_and_api_failures_without_echoing_response_or_token() {
        let (push, listener) = fixture().await;
        let token = push.settings.token.as_str();
        let body = json!({"code": 904, "msg": token}).to_string();
        let invalid = format!("not JSON: {token}");
        for (status, headers, response, expected) in [
            (201, "", body.as_str(), "PushPlus HTTP 201"),
            (
                307,
                "Location: /redirected\r\n",
                body.as_str(),
                "PushPlus HTTP 307",
            ),
            (503, "", body.as_str(), "PushPlus HTTP 503"),
            (
                200,
                "",
                body.as_str(),
                "PushPlus rejected the notification (code 904)",
            ),
            (
                200,
                "",
                invalid.as_str(),
                "invalid or unreadable PushPlus response",
            ),
        ] {
            let peer = async {
                let (stream, _) = request(&listener).await;
                reply(stream, status, headers, response).await;
            };
            let (result, ()) = tokio::join!(push.send("test", "test"), peer);
            let error = result.unwrap_err();
            assert!(format!("{error:?}") == expected);
            assert!(!format!("{error:#}").contains(token));
        }
        drop(listener);
        let error = push.send("test", "test").await.unwrap_err();
        assert_eq!(error.to_string(), "PushPlus request failed or timed out");
    }

    #[tokio::test]
    async fn cooldown_is_per_key_and_finish_drains_accepted_messages() {
        let (push, listener) = fixture().await;
        let notifier = Notifier::start(push);
        notifier.try_alert(Some("A"), 600, "first".into(), "".into());
        notifier.try_alert(Some("A"), 600, "duplicate".into(), "".into());
        notifier.try_alert(Some("B"), 600, "distinct".into(), "".into());
        notifier.try_alert(Some("A"), 0, "no cooldown".into(), "".into());
        notifier.try_alert(None, 600, "no key".into(), "".into());
        let peer = async {
            for expected in ["first", "distinct", "no cooldown", "no key"] {
                let (stream, body) = request(&listener).await;
                assert_eq!(body["title"], expected);
                reply(stream, 200, "", r#"{"code":200}"#).await;
            }
        };
        tokio::join!(notifier.finish(None), peer);
    }

    #[tokio::test]
    async fn full_queue_drops_without_waiting_and_final_bypasses_stalled_request() {
        let (push, listener) = fixture().await;
        let notifier = Notifier::start(push);
        notifier.try_alert(None, 0, "stalled".into(), "".into());
        let (_stalled, first) = request(&listener).await;
        assert_eq!(first["title"], "stalled");
        for _ in 0..QUEUE_SIZE + 1 {
            notifier.try_alert(None, 0, "queued".into(), "".into());
        }
        notifier.try_alert(Some("not enqueued"), 600, "dropped".into(), "".into());
        let worker = notifier.worker.as_ref().unwrap();
        assert_eq!(worker.tx.capacity(), 0);
        assert!(worker.sent_at.try_lock().unwrap().is_empty());

        let peer = async {
            let (stream, body) = request(&listener).await;
            assert_eq!(body["title"], "final");
            reply(stream, 200, "", r#"{"code":200}"#).await;
        };
        let bounded = time::timeout(
            FINISH_TIMEOUT + Duration::from_secs(1),
            notifier.finish(Some(("final".into(), "summary".into()))),
        );
        let (done, ()) = tokio::join!(bounded, peer);
        assert!(
            done.is_ok(),
            "finish waited for the stalled five-second request"
        );
    }
}
