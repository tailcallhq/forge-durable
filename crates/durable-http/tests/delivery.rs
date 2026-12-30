//! Delivers tasks over real HTTP, and gets real tokens from a stand-in for Google.

use std::io;
use std::num::{NonZeroU32, NonZeroUsize};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axum::extract::Query;
use axum::http::StatusCode;
use axum::routing::{any, get};
use axum::{Json, Router};
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use durable::{
    ClaimedTask, Cmd, Context, Delivery, Destination, Engine, Failure, Handler, Instance,
    InstanceId, Memory, OrgId, Owner, Program, ProgramId, Runner, RunnerOptions, Storage, Task,
    UserId,
};
use durable_http::{
    Access, Error, GoogleAccess, GoogleAccessOptions, GoogleIdentity, Http, HttpOptions, Identity,
    service,
};
use jsonwebtoken::{Algorithm, EncodingKey, Header};
use pretty_assertions::assert_eq;
use reqwest::Url;
use rsa::RsaPrivateKey;
use rsa::pkcs1::EncodeRsaPrivateKey;
use rsa::traits::PublicKeyParts;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::net::TcpListener;

const SECOND: Duration = Duration::from_secs(1);

const WORKER_EMAIL: &str = "worker@project.iam.gserviceaccount.com";

const HTTP: HttpOptions = HttpOptions {
    connect_timeout: SECOND,
    timeout: Duration::from_secs(20),
};

const RUNNER: RunnerOptions = RunnerOptions {
    lease: Duration::from_secs(30),
    lease_renewals: NonZeroU32::new(2).unwrap(),
    max_attempts: NonZeroU32::new(3).unwrap(),
    min_backoff: SECOND,
    backoff_factor: NonZeroU32::new(2).unwrap(),
    max_backoff: SECOND,
    unreadable_delay: SECOND,
    max_event_batch: NonZeroUsize::new(10).unwrap(),
    store_timeout: SECOND,
    store_retry_interval: SECOND,
};

/// Starts each command it is told to, and lists the finished ones.
struct Echo;

impl Program for Echo {
    type State = Vec<String>;
    type Event = Result<String, String>;
    type Command = String;

    fn id(&self) -> ProgramId {
        ProgramId::new("echo".into()).unwrap()
    }

    fn update(&self, event: Self::Event, mut done: Vec<String>) -> (Cmd<String>, Vec<String>) {
        match event {
            Ok(command) => (Cmd::run(command), done),
            Err(result) => {
                done.push(result);
                (Cmd::none(), done)
            }
        }
    }

    fn failed(&self, command: String, failure: Failure) -> Self::Event {
        Err(format!("{command} {failure:?}"))
    }
}

struct Echoer;

impl Handler<Echo> for Echoer {
    type Error = io::Error;

    async fn handle(
        &self,
        ctx: &Context<Result<String, String>>,
        task: Task<String>,
    ) -> io::Result<()> {
        match task.command.as_str() {
            "slow" => tokio::time::sleep(SECOND).await,
            "panic" => panic!("simulated crash"),
            _ => {}
        }
        let (owner, command) = (task.instance.owner, task.command);
        let (org, user) = (owner.org_id.as_str(), owner.user_id.as_str());
        ctx.dispatch(Err(format!("{command} for {user} in {org}")));
        Ok(())
    }
}

async fn serve(app: Router) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await });
    address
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

fn echo_service(engine: &Engine<Echo, Memory>, access: Access) -> Router {
    let runner = Runner::new(engine.clone(), Echoer, RUNNER);
    Router::new().nest("/durable/echo", service(runner, access))
}

/// The task of a command that was sent to the program at this address.
async fn claim(engine: &Engine<Echo, Memory>, command: &str, address: &str) -> ClaimedTask {
    engine.register(address).await.unwrap();
    engine.send(&instance(), Ok(command.into())).await.unwrap();
    let mut claimed = engine
        .storage()
        .claim(None, 1, 1, RUNNER.lease)
        .await
        .unwrap();
    claimed.remove(0)
}

fn anonymous() -> Http {
    Http::new(Identity::Anonymous, HTTP).unwrap()
}

#[tokio::test]
async fn runs_a_command_in_another_service() {
    let engine = Engine::new(Echo, Memory::default());
    let address = serve(echo_service(&engine, Access::Anyone)).await + "/durable/echo";

    // More than the 2 MB that Axum allows by default, as JSON escapes it twice.
    let large = "\"\n".repeat(300_000);
    for command in ["hello", &large] {
        let task = claim(&engine, command, &address).await;
        let delivery = anonymous().deliver(task).await;
        assert!(matches!(delivery, Delivery::Handled), "{delivery:?}");
    }
    let expected = ["hello", &large].map(|command| format!("{command} for user in org"));
    let state = engine.state(&instance()).await.unwrap().unwrap();
    assert!(state == expected);
}

#[tokio::test]
async fn a_command_goes_on_after_the_worker_stops_waiting() {
    let engine = Engine::new(Echo, Memory::default());
    let address = serve(echo_service(&engine, Access::Anyone)).await + "/durable/echo";
    let task = claim(&engine, "slow", &address).await;

    let options = HttpOptions {
        timeout: Duration::from_millis(500),
        ..HTTP
    };
    let http = Http::new(Identity::Anonymous, options).unwrap();
    let delivery = http.deliver(task).await;
    assert!(
        matches!(delivery, Delivery::Unknown(Error::Request(_))),
        "{delivery:?}"
    );
    tokio::time::sleep(SECOND).await;
    let state = engine.state(&instance()).await.unwrap().unwrap();
    assert_eq!(state, ["slow for user in org"]);
}

#[tokio::test]
async fn tells_a_task_that_did_not_start_from_one_that_may_have() {
    let engine = Engine::new(Echo, Memory::default());
    let app = echo_service(&engine, Access::Anyone)
        .route(
            "/redirect",
            any(|| async { (StatusCode::FOUND, [("location", "/")]) }),
        )
        .route("/ok", any(|| async { "a page" }))
        .route("/error", any(|| async { StatusCode::BAD_GATEWAY }));
    let service = serve(app).await;

    for (address, command, is_refused) in [
        // Port 1 is reserved and nothing listens on it.
        ("http://127.0.0.1:1".into(), "a", true),
        ("harness".into(), "a", true),
        ("file:///etc/passwd".into(), "a", true),
        (format!("{service}/missing"), "a", true),
        (format!("{service}/redirect"), "a", true),
        (format!("{service}/ok"), "a", true),
        (format!("{service}/error"), "a", false),
        (format!("{service}/durable/echo"), "panic", false),
    ] {
        let task = claim(&engine, command, &address).await;
        let delivery = anonymous().deliver(task).await;
        let refused = match delivery {
            Delivery::Refused(_) => true,
            Delivery::Unknown(_) => false,
            Delivery::Handled => panic!("{address} handled it"),
        };
        assert_eq!(refused, is_refused, "{address}");
    }
}

#[tokio::test]
async fn a_service_refuses_tasks_of_another_program() {
    let engine = Engine::new(Echo, Memory::default());
    let address = serve(echo_service(&engine, Access::Anyone)).await + "/durable/echo";
    let task = ClaimedTask {
        program: ProgramId::new("other".into()).unwrap(),
        ..claim(&engine, "a", &address).await
    };

    let delivery = anonymous().deliver(task).await;
    assert!(
        matches!(
            delivery,
            Delivery::Refused(Error::Status(StatusCode::NOT_FOUND))
        ),
        "{delivery:?}"
    );
    assert_eq!(engine.state(&instance()).await.unwrap(), Some(Vec::new()));
}

#[derive(Deserialize)]
struct TokenRequest {
    audience: String,
    format: String,
}

/// A metadata server at `/token`, whose claims `change` can alter, and the keys at `/keys`.
async fn google(change: Arc<Mutex<Value>>) -> String {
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
            "email": WORKER_EMAIL,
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

#[tokio::test]
async fn takes_tasks_only_from_the_service_account_of_the_worker() {
    let change = Arc::new(Mutex::new(json!({})));
    let google = google(change.clone()).await;
    let url = |path: &str| Url::parse(&format!("{google}{path}")).unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let access = GoogleAccess::new(GoogleAccessOptions {
        audience: origin.clone(),
        worker_email: WORKER_EMAIL.into(),
        keys_url: url("/keys"),
        keys_timeout: SECOND,
        keys_max_age: SECOND,
    });
    let engine = Engine::new(Echo, Memory::default());
    let app = echo_service(&engine, Access::Google(access.unwrap()));
    tokio::spawn(async move { axum::serve(listener, app).await });
    let address = origin + "/durable/echo";

    let identity = GoogleIdentity::new(url("/token"), SECOND).unwrap();
    let google = Http::new(Identity::Google(identity), HTTP).unwrap();
    let is_unauthorized = |delivery: &Delivery<Error>| {
        matches!(
            delivery,
            Delivery::Refused(Error::Status(StatusCode::UNAUTHORIZED))
        )
    };
    let task = claim(&engine, "a", &address).await;
    let delivery = anonymous().deliver(task).await;
    assert!(is_unauthorized(&delivery), "{delivery:?}");
    for wrong in [
        json!({ "iss": "https://example.com" }),
        json!({ "aud": "http://127.0.0.1:1" }),
        json!({ "exp": 1 }),
        json!({ "email": "other@project.iam.gserviceaccount.com" }),
        json!({ "email_verified": false }),
    ] {
        *change.lock().unwrap() = wrong.clone();
        let task = claim(&engine, "a", &address).await;
        let delivery = google.deliver(task).await;
        assert!(is_unauthorized(&delivery), "{wrong}: {delivery:?}");
    }
    assert_eq!(engine.state(&instance()).await.unwrap(), Some(Vec::new()));

    *change.lock().unwrap() = json!({});
    let task = claim(&engine, "b", &address).await;
    let delivery = google.deliver(task).await;
    assert!(matches!(delivery, Delivery::Handled), "{delivery:?}");
}
