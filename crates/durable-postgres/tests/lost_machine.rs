//! Machines and networks that fail or are slow in the middle of a commit. Uses the
//! Postgres of `TEST_DATABASE_URL`.

use std::convert::Infallible;
use std::future::pending;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::time::Duration;

use durable::{
    Cmd, Context, Engine, Failure, Handler, Instance, InstanceId, OrgId, Owner, Program, ProgramId,
    Task, UserId, Worker, WorkerOptions,
};
use durable_postgres::{Limits, Postgres};
use pretty_assertions::assert_eq;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::{sleep, timeout};
use uuid::Uuid;

const OPTIONS: WorkerOptions = WorkerOptions::builder()
    .lease(Duration::from_secs(6))
    .build();

fn url() -> String {
    std::env::var("TEST_DATABASE_URL")
        .expect("TEST_DATABASE_URL must name a Postgres database for tests; see docs/guide.md")
}

/// Counts the results of its commands.
struct Count(ProgramId);

#[derive(Clone, Copy)]
enum Event {
    Requested,
    Done,
}

impl Program for Count {
    type State = u32;
    type Event = Event;
    type Command = ();

    fn id(&self) -> ProgramId {
        self.0.clone()
    }

    fn update(&self, event: Event, done: u32) -> (Cmd<()>, u32) {
        match event {
            Event::Requested => (Cmd::run(()), done),
            Event::Done => (Cmd::none(), done + 1),
        }
    }

    fn failed(&self, (): (), failure: Failure) -> Event {
        panic!("the command failed: {failure:?}")
    }

    fn resumed(&self) -> Event {
        panic!("nothing resumes the instance")
    }
}

struct Quick;

impl Handler<Count> for Quick {
    type Error = Infallible;

    async fn handle(&self, context: &Context<Event>, _: Task<()>) -> Result<(), Infallible> {
        context.dispatch(Event::Done);
        Ok(())
    }
}

fn instance() -> Instance {
    Instance {
        owner: Owner {
            org_id: OrgId::new("org".into()).unwrap(),
            user_id: UserId::new("user".into()).unwrap(),
        },
        id: InstanceId::new("count".into()).unwrap(),
    }
}

fn engine(url: &str, program: &ProgramId, operation_timeout: Duration) -> Engine<Count, Postgres> {
    let limits = Limits {
        operation_timeout,
        connection_timeout: operation_timeout,
        max_connections: 5,
    };
    Engine::new(Count(program.clone()), Postgres::new(url, limits).unwrap())
}

/// A network between a machine and Postgres.
struct Network {
    /// Of Postgres, through this network.
    url: String,
    is_lost: Arc<AtomicBool>,
}

impl Network {
    /// Takes this long for each message to Postgres.
    async fn slow(delay: Duration) -> Self {
        Self::start(delay, false).await
    }

    /// Loses the machine right before its first `COMMIT` gets through: nothing passes any
    /// more, and nobody closes the connections.
    async fn lost_at_commit() -> Self {
        Self::start(Duration::ZERO, true).await
    }

    async fn start(delay: Duration, ends_at_commit: bool) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy = listener.local_addr().unwrap().to_string();
        let url = url();
        let (_, address) = url.split_once('@').unwrap();
        let (postgres, _) = address.split_once('/').unwrap();
        let (url, postgres) = (url.replacen(postgres, &proxy, 1), postgres.to_owned());
        let is_lost = Arc::new(AtomicBool::new(false));
        let lost = is_lost.clone();
        tokio::spawn(async move {
            loop {
                let (client, _) = listener.accept().await.unwrap();
                let server = TcpStream::connect(&postgres).await.unwrap();
                let (from_client, to_client) = client.into_split();
                let (from_server, to_server) = server.into_split();
                let requests = forward(from_client, to_server, delay, ends_at_commit, lost.clone());
                tokio::spawn(requests);
                let answers = forward(from_server, to_client, Duration::ZERO, false, lost.clone());
                tokio::spawn(answers);
            }
        });
        Self { url, is_lost }
    }

    async fn wait_until_lost(&self) {
        let lost = async {
            while !self.is_lost.load(SeqCst) {
                sleep(Duration::from_millis(10)).await;
            }
        };
        let waited = timeout(Duration::from_secs(30), lost).await;
        waited.expect("the machine never commits");
    }
}

async fn forward(
    mut from: impl AsyncRead + Unpin,
    mut to: impl AsyncWrite + Unpin,
    delay: Duration,
    ends_at_commit: bool,
    is_lost: Arc<AtomicBool>,
) {
    let mut bytes = vec![0; 65536];
    loop {
        let count = from.read(&mut bytes).await.unwrap_or(0);
        // With the end of the statement, as other statements can have the word in them.
        let commits = bytes[..count].windows(7).any(|part| part == b"COMMIT\0");
        if ends_at_commit && commits {
            is_lost.store(true, SeqCst);
        }
        if is_lost.load(SeqCst) {
            pending::<()>().await;
        }
        sleep(delay).await;
        if count == 0 || to.write_all(&bytes[..count]).await.is_err() {
            return;
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn another_worker_takes_over_from_a_machine_lost_in_a_commit() {
    let program = ProgramId::new(format!("test-{}", Uuid::new_v4())).unwrap();
    let healthy = engine(&url(), &program, Duration::from_secs(5));
    healthy.storage().migrate().await.unwrap();
    healthy.send(&instance(), Event::Requested).await.unwrap();
    let network = Network::lost_at_commit().await;
    let lost = engine(&network.url, &program, Duration::from_secs(2));
    let worker = Worker::new(lost, Quick, OPTIONS);
    let machine = tokio::spawn(async move { worker.run(pending()).await });
    network.wait_until_lost().await;
    machine.abort();

    let worker = Worker::new(healthy.clone(), Quick, OPTIONS);
    tokio::spawn(async move { worker.run(pending()).await });
    let taken_over = async {
        while healthy.state(&instance()).await.unwrap() != Some(1) {
            sleep(Duration::from_millis(50)).await;
        }
    };
    let actual = timeout(Duration::from_secs(30), taken_over).await;

    assert!(actual.is_ok(), "no other worker stored the result");
    healthy.send(&instance(), Event::Requested).await.unwrap();
    assert!(healthy.stop(&instance()).await.unwrap());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_slow_network_does_not_cut_off_a_commit() {
    let program = ProgramId::new(format!("test-{}", Uuid::new_v4())).unwrap();
    let limit = Duration::from_secs(20);
    engine(&url(), &program, limit)
        .storage()
        .migrate()
        .await
        .unwrap();
    let network = Network::slow(Duration::from_millis(200)).await;
    let slow = engine(&network.url, &program, limit);

    slow.send(&instance(), Event::Requested).await.unwrap();

    let actual = slow.state(&instance()).await.unwrap();
    let expected = Some(0);
    assert_eq!(actual, expected);
}
