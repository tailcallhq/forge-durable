//! Runs a program in another service over real HTTP, and gets real tokens from a stand-in
//! for Google.

use std::future::pending;
use std::io;
use std::num::{NonZeroU32, NonZeroUsize};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axum::extract::Query;
use axum::http::StatusCode;
use axum::routing::{any, get};
use axum::{Json, Router};
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use durable::{
    Attempt, Cmd, Context, Engine, Failure, Handler, Instance, InstanceId, Memory, OrgId, Owner,
    Program, ProgramId, Rules, Runner, Task, UserId, Worker, WorkerOptions,
};
use durable_http::{
    Access, Error, GoogleAccess, GoogleAccessOptions, GoogleIdentity, Identity, Remote,
    RemoteOptions, WorkerClient, WorkerClientOptions, events, events_path, service,
};
use jsonwebtoken::{Algorithm, EncodingKey, Header};
use pretty_assertions::assert_eq;
use reqwest::Url;
use rsa::RsaPrivateKey;
use rsa::pkcs1::EncodeRsaPrivateKey;
use rsa::traits::PublicKeyParts;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::time::{sleep, timeout};
use uuid::Uuid;

const SECOND: Duration = Duration::from_secs(1);

const CALLER_EMAIL: &str = "caller@project.iam.gserviceaccount.com";

const REMOTE: RemoteOptions = RemoteOptions {
    connect_timeout: SECOND,
    update_timeout: Duration::from_secs(20),
    run_timeout: Duration::from_secs(20),
};

const CLIENT: WorkerClientOptions = WorkerClientOptions {
    connect_timeout: SECOND,
    timeout: Duration::from_secs(20),
};

const WORKER: WorkerOptions = WorkerOptions {
    concurrency: NonZeroUsize::new(5).unwrap(),
    lease: SECOND,
    lease_renewals: NonZeroU32::new(2).unwrap(),
    poll_interval: Duration::from_millis(20),
    takeover_interval: Duration::ZERO,
    takeover_jitter: Duration::ZERO,
    max_attempts: NonZeroU32::new(2).unwrap(),
    min_backoff: Duration::from_millis(20),
    backoff_factor: NonZeroU32::MIN,
    max_backoff: Duration::from_millis(20),
    refused_delay: Duration::from_millis(20),
    max_event_batch: NonZeroUsize::new(10).unwrap(),
    store_timeout: SECOND,
    store_retry_interval: Duration::from_millis(20),
};

/// Starts each command that it is told to, and lists what happened.
struct Echo;

#[derive(Debug, Clone, Serialize, Deserialize)]
enum Event {
    Asked(String),
    Happened(String),
}

impl Program for Echo {
    type State = Vec<String>;
    type Event = Event;
    type Command = String;

    fn id(&self) -> ProgramId {
        ProgramId::new("echo".into()).unwrap()
    }

    fn update(&self, event: Event, mut log: Vec<String>) -> (Cmd<String>, Vec<String>) {
        match event {
            Event::Asked(command) => (Cmd::run(command), log),
            Event::Happened(what) => {
                log.push(what);
                (Cmd::none(), log)
            }
        }
    }

    fn failed(&self, command: String, failure: Failure) -> Event {
        Event::Happened(format!("{command} {failure:?}"))
    }
}

/// Notes when a command that never ends is stopped.
#[derive(Clone, Default)]
struct Echoer {
    stopped: Arc<AtomicBool>,
}

struct SetOnDrop(Arc<AtomicBool>);

impl Drop for SetOnDrop {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Relaxed);
    }
}

impl Handler<Echo> for Echoer {
    type Error = io::Error;

    async fn handle(&self, ctx: &Context<Event>, task: Task<String>) -> io::Result<()> {
        match task.command.as_str() {
            "fail" => return Err(io::Error::other("no luck")),
            "panic" => panic!("simulated crash"),
            "endless" => {
                ctx.dispatch(Event::Happened("started".into()));
                let _guard = SetOnDrop(self.stopped.clone());
                pending::<()>().await;
            }
            _ => {}
        }
        let (owner, command) = (task.instance.owner, task.command);
        let (org, user) = (owner.org_id.as_str(), owner.user_id.as_str());
        ctx.dispatch(Event::Happened(format!("{command} for {user} in {org}")));
        Ok(())
    }
}

async fn serve(app: Router) -> Url {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await });
    Url::parse(&url).unwrap()
}

fn instance() -> Instance {
    Instance {
        owner: Owner {
            org_id: OrgId::new("org".into()).unwrap(),
            user_id: UserId::new("user".into()).unwrap(),
        },
        id: InstanceId::new("1".into()).unwrap(),
    }
}

fn echo_service(echoer: Echoer, access: Access) -> Router {
    Router::new().nest("/durable/echo", service(Echo, echoer, access))
}

fn remote(program: &str, url: Url, identity: Identity) -> Remote {
    let program = ProgramId::new(program.into()).unwrap();
    Remote::new(program, url, identity, REMOTE).unwrap()
}

/// Starts a service and a worker that runs its program, and returns a client of both.
async fn start(echoer: Echoer) -> WorkerClient<Echo> {
    let service = serve(echo_service(echoer, Access::Anyone)).await;
    let url = service.join("/durable/echo").unwrap();
    let echo = remote("echo", url, Identity::Anonymous);
    let engine = Engine::new(echo.clone(), Memory::default());
    let app = Router::new().nest(
        &events_path(&Echo.id()),
        events(engine.clone(), Access::Anyone),
    );
    let worker = Worker::new(engine, echo, WORKER);
    tokio::spawn(async move { worker.run(pending()).await });
    client(&serve(app).await, Identity::Anonymous)
}

fn client(worker: &Url, identity: Identity) -> WorkerClient<Echo> {
    WorkerClient::new(&Echo.id(), worker, identity, CLIENT).unwrap()
}

async fn wait_for_state(client: &WorkerClient<Echo>, expected: &[String]) {
    let reached = async {
        while client.state(&instance()).await.unwrap().unwrap() != expected {
            sleep(Duration::from_millis(20)).await;
        }
    };
    if timeout(Duration::from_secs(20), reached).await.is_err() {
        let state = client.state(&instance()).await.unwrap();
        assert_eq!(state.as_deref(), Some(expected));
    }
}

#[tokio::test]
async fn runs_a_program_that_has_no_storage() {
    let client = start(Echoer::default()).await;
    assert_eq!(client.state(&instance()).await.unwrap(), None);

    // More than the 2 MB that Axum allows by default.
    let large = "\"\n".repeat(600_000);
    let mut expected = Vec::new();
    for command in ["hello", &large] {
        let event = Event::Asked(command.into());
        client.send(&instance(), &event).await.unwrap();
        expected.push(format!("{command} for user in org"));
        wait_for_state(&client, &expected).await;
    }
    for _ in 0..2 {
        let event = Event::Happened("once".into());
        client
            .send_once(&instance(), Uuid::nil(), &event)
            .await
            .unwrap();
    }
    expected.push("once".into());
    wait_for_state(&client, &expected).await;
}

#[tokio::test]
async fn the_program_hears_of_every_failure() {
    let client = start(Echoer::default()).await;
    let mut expected = Vec::new();
    for (command, failure) in [
        ("fail", Failure::Failed("no luck".into())),
        ("panic", Failure::Interrupted),
    ] {
        let event = Event::Asked(command.into());
        client.send(&instance(), &event).await.unwrap();
        expected.push(format!("{command} {failure:?}"));
        wait_for_state(&client, &expected).await;
    }
}

#[tokio::test]
async fn events_arrive_while_the_command_runs() {
    let client = start(Echoer::default()).await;
    let event = Event::Asked("endless".into());
    client.send(&instance(), &event).await.unwrap();
    wait_for_state(&client, &["started".into()]).await;
}

fn task(command: &str) -> Task<String> {
    Task {
        id: Uuid::nil(),
        instance: instance(),
        attempt: 1,
        command: command.into(),
    }
}

#[tokio::test]
async fn a_command_stops_when_the_worker_goes_away() {
    let echoer = Echoer::default();
    let service = serve(echo_service(echoer.clone(), Access::Anyone)).await;
    let url = service.join("/durable/echo").unwrap();
    let echo = remote("echo", url, Identity::Anonymous);

    let (ctx, mut events) = Context::channel();
    let run = tokio::spawn(async move { echo.run(&ctx, task(r#""endless""#)).await });
    events.recv().await.unwrap();
    assert!(!echoer.stopped.load(Ordering::Relaxed));
    run.abort();
    let stopped = async {
        while !echoer.stopped.load(Ordering::Relaxed) {
            sleep(Duration::from_millis(20)).await;
        }
    };
    timeout(Duration::from_secs(20), stopped).await.unwrap();
}

#[tokio::test]
async fn tells_a_command_that_did_not_start_from_one_that_may_have() {
    let app = echo_service(Echoer::default(), Access::Anyone)
        .route(
            "/redirect/run",
            any(|| async { (StatusCode::FOUND, [("location", "/")]) }),
        )
        .route("/page/run", any(|| async { "a page" }))
        .route("/error/run", any(|| async { StatusCode::BAD_GATEWAY }));
    let service = serve(app).await;
    let at = |path: &str| service.join(path).unwrap();

    for (program, url, command, is_refused) in [
        // Port 1 is reserved and nothing listens on it.
        (
            "echo",
            Url::parse("http://127.0.0.1:1").unwrap(),
            r#""a""#,
            true,
        ),
        ("echo", at("/missing"), r#""a""#, true),
        ("echo", at("/redirect"), r#""a""#, true),
        ("other", at("/durable/echo"), r#""a""#, true),
        // Such as a command of a newer release.
        ("echo", at("/durable/echo"), "7", true),
        ("echo", at("/durable/echo"), r#""panic""#, false),
        ("echo", at("/error"), r#""a""#, false),
        ("echo", at("/page"), r#""a""#, false),
    ] {
        let remote = remote(program, url.clone(), Identity::Anonymous);
        let (ctx, _events) = Context::channel();
        let attempt = remote.run(&ctx, task(command)).await;
        let is_expected = match &attempt {
            Attempt::Refused(_) => is_refused,
            Attempt::Lost(_) => !is_refused,
            Attempt::Done | Attempt::Failed(_) => false,
        };
        assert!(is_expected, "{program} {url} {command}: {attempt:?}");
    }
}

#[derive(Deserialize)]
struct TokenRequest {
    audience: String,
    format: String,
}

/// A metadata server at `/token`, whose claims `change` can alter, and the keys at `/keys`.
async fn google(change: Arc<Mutex<Value>>) -> Url {
    let mut rng = rsa::rand_core::OsRng;
    let key = RsaPrivateKey::new(&mut rng, 2048).unwrap();
    let encoding = EncodingKey::from_rsa_der(key.to_pkcs1_der().unwrap().as_bytes());
    let base64url = |number: &rsa::BigUint| URL_SAFE_NO_PAD.encode(number.to_bytes_be());
    let keys = json!({ "keys": [{
        "kty": "RSA", "use": "sig", "alg": "RS256", "kid": "1",
        "n": base64url(key.n()), "e": base64url(key.e()),
    }] });

    let token = async move |Query(request): Query<TokenRequest>| {
        assert_eq!(request.format, "full");
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
        let mut claims = json!({
            "iss": "https://accounts.google.com",
            "aud": request.audience,
            "exp": now.as_secs() + 3600,
            "email": CALLER_EMAIL,
            "email_verified": true,
        });
        let change = change.lock().unwrap().clone();
        claims
            .as_object_mut()
            .unwrap()
            .extend(change.as_object().unwrap().clone());
        let header = Header {
            kid: Some("1".into()),
            ..Header::new(Algorithm::RS256)
        };
        jsonwebtoken::encode(&header, &claims, &encoding).unwrap()
    };
    let app = Router::new()
        .route("/token", get(token))
        .route("/keys", get(async move || Json(keys)));
    serve(app).await
}

fn is_unauthorized<T>(result: &Result<T, Error>) -> bool {
    matches!(result, Err(Error::Status(StatusCode::UNAUTHORIZED)))
}

#[tokio::test]
async fn both_sides_let_in_only_the_service_account_that_they_expect() {
    let change = Arc::new(Mutex::new(json!({})));
    let google = google(change.clone()).await;
    let url = |path: &str| google.join(path).unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let access = GoogleAccess::new(GoogleAccessOptions {
        audience: origin.clone(),
        caller_email: CALLER_EMAIL.into(),
        keys_url: url("/keys"),
        keys_timeout: SECOND,
        keys_max_age: SECOND,
    });
    let access = Access::Google(access.unwrap());
    let origin = Url::parse(&origin).unwrap();
    let service_url = origin.join("/durable/echo").unwrap();

    // The service and the worker are in one process here, at different paths.
    let identity = GoogleIdentity::new(url("/token"), SECOND).unwrap();
    let identity = Identity::Google(identity);
    let known = remote("echo", service_url.clone(), identity.clone());
    let engine = Engine::new(known.clone(), Memory::default());
    let app = echo_service(Echoer::default(), access.clone())
        .nest(&events_path(&Echo.id()), events(engine, access));
    tokio::spawn(async move { axum::serve(listener, app).await });

    let stranger = remote("echo", service_url, Identity::Anonymous);
    assert!(is_unauthorized(&stranger.next(None, &[]).await));
    let stranger = client(&origin, Identity::Anonymous);
    assert!(is_unauthorized(&stranger.state(&instance()).await));

    let friend = client(&origin, identity);
    for wrong in [
        json!({ "iss": "https://example.com" }),
        json!({ "aud": "http://127.0.0.1:1" }),
        json!({ "exp": 1 }),
        json!({ "email": "other@project.iam.gserviceaccount.com" }),
        json!({ "email_verified": false }),
    ] {
        *change.lock().unwrap() = wrong.clone();
        assert!(is_unauthorized(&known.next(None, &[]).await), "{wrong}");
        assert!(is_unauthorized(&friend.state(&instance()).await), "{wrong}");
    }

    *change.lock().unwrap() = json!({});
    let event = Event::Happened("a".into());
    friend.send(&instance(), &event).await.unwrap();
    let state = friend.state(&instance()).await.unwrap();
    assert_eq!(state.unwrap(), ["a"]);
}
