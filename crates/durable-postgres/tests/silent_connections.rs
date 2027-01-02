//! The network forgets all open connections without closing them, as a firewall can. New
//! ones work at any time. Uses the Postgres of `TEST_DATABASE_URL`.

use std::convert::Infallible;
use std::future::pending;
use std::num::NonZeroU32;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::time::Duration;

use durable::{
    Cmd, Context, Engine, Failure, Handler, Instance, InstanceId, OrgId, Owner, Program, ProgramId,
    Task, UserId, Worker, WorkerOptions,
};
use durable_postgres::{Limits, Postgres};
use pretty_assertions::assert_eq;
use tokio::io::copy_bidirectional;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio::task::JoinSet;
use tokio::time::{sleep, timeout};
use uuid::Uuid;

const MAX_CONNECTIONS: usize = 10;

fn url() -> String {
    std::env::var("TEST_DATABASE_URL")
        .expect("TEST_DATABASE_URL must name a Postgres database for tests; see docs/guide.md")
}

/// Runs one command on "start", and keeps every event.
struct Job(ProgramId);

impl Program for Job {
    type State = Vec<String>;
    type Event = String;
    type Command = ();

    fn id(&self) -> ProgramId {
        self.0.clone()
    }

    fn update(&self, event: String, mut state: Vec<String>) -> (Cmd<()>, Vec<String>) {
        let cmd = if event == "start" {
            Cmd::run(()).max_attempts(NonZeroU32::MIN)
        } else {
            Cmd::none()
        };
        state.push(event);
        (cmd, state)
    }

    fn failed(&self, (): (), failure: Failure) -> String {
        format!("{failure:?}")
    }

    fn resumed(&self) -> String {
        "resumed".into()
    }
}

/// Takes longer than the lease of the test.
struct Long;

impl Handler<Job> for Long {
    type Error = Infallible;

    async fn handle(&self, context: &Context<String>, _: Task<()>) -> Result<(), Infallible> {
        sleep(Duration::from_secs(16)).await;
        context.dispatch("done".into());
        Ok(())
    }
}

/// Between the engine and Postgres.
struct Network {
    url: String,
    /// Connections since the start.
    opened: Arc<AtomicUsize>,
    cut: watch::Sender<()>,
}

impl Network {
    async fn start() -> Self {
        let url = url();
        let address = url.split(['@', '/']).nth(3).unwrap().to_owned();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy = listener.local_addr().unwrap().to_string();
        let network = Self {
            url: url.replace(&address, &proxy),
            opened: Arc::default(),
            cut: watch::Sender::new(()),
        };
        let (opened, cut) = (network.opened.clone(), network.cut.clone());
        tokio::spawn(async move {
            loop {
                let (mut client, _) = listener.accept().await.unwrap();
                let mut server = TcpStream::connect(&address).await.unwrap();
                opened.fetch_add(1, SeqCst);
                let mut cut = cut.subscribe();
                tokio::spawn(async move {
                    tokio::select! {
                        _ = copy_bidirectional(&mut client, &mut server) => return,
                        _ = cut.changed() => {}
                    }
                    pending::<()>().await; // Both sockets stay open.
                });
            }
        });
        network
    }

    /// Makes the connections silent that are open now.
    fn forget_connections(&self) {
        self.cut.send_replace(());
    }
}

struct Setup {
    network: Network,
    /// With `MAX_CONNECTIONS` idle connections through the network.
    engine: Engine<Job, Postgres>,
    /// Not through the network.
    observer: Engine<Job, Postgres>,
    instance: Instance,
}

impl Setup {
    async fn new(operation_timeout: Duration, connection_timeout: Duration) -> Self {
        let network = Network::start().await;
        let program = ProgramId::new(format!("test-{}", Uuid::new_v4())).unwrap();
        let limits = Limits {
            operation_timeout,
            connection_timeout,
            max_connections: MAX_CONNECTIONS,
        };
        let engine = |url: &str| {
            let postgres = Postgres::new(url, limits).unwrap();
            Engine::new(Job(program.clone()), postgres)
        };
        let setup = Self {
            engine: engine(&network.url),
            observer: engine(&url()),
            network,
            instance: Instance {
                owner: Owner {
                    org_id: OrgId::new("org".into()).unwrap(),
                    user_id: UserId::new("user".into()).unwrap(),
                },
                id: InstanceId::new("instance".into()).unwrap(),
            },
        };
        setup.observer.storage().migrate().await.unwrap();
        while setup.network.opened.load(SeqCst) < MAX_CONNECTIONS {
            setup.read_at_once(2 * MAX_CONNECTIONS).await;
        }
        setup
    }

    /// Reads the state many times at the same time. Returns how many reads succeeded.
    async fn read_at_once(&self, count: usize) -> usize {
        let mut reads = JoinSet::new();
        for _ in 0..count {
            let (engine, instance) = (self.engine.clone(), self.instance.clone());
            reads.spawn(async move { engine.state(&instance).await.is_ok() });
        }
        let results = reads.join_all().await;
        results.into_iter().filter(|is_ok| *is_ok).count()
    }

    async fn send(&self, event: &str) {
        let sent = self.engine.send(&self.instance, event.into()).await;
        sent.unwrap();
    }

    /// Waits for this many events.
    async fn events(&self, count: usize) -> Vec<String> {
        let events = async {
            loop {
                let state = self.observer.state(&self.instance).await.unwrap();
                match state {
                    Some(events) if events.len() >= count => return events,
                    _ => sleep(Duration::from_millis(100)).await,
                }
            }
        };
        let events = timeout(Duration::from_secs(60), events).await;
        events.expect("the events do not arrive")
    }
}

/// With limits as the guide asks for: a third of the lease.
#[tokio::test(flavor = "multi_thread")]
async fn a_running_command_keeps_its_lease() {
    let limit = Duration::from_secs(4);
    let setup = Setup::new(limit, limit).await;
    setup.send("start").await;
    let options = WorkerOptions::builder()
        .lease(3 * limit)
        .poll_interval(Duration::from_millis(200))
        .build();
    let worker = Worker::new(setup.engine.clone(), Long, options);
    tokio::spawn(async move { worker.run(pending()).await });
    sleep(Duration::from_secs(1)).await;

    setup.network.forget_connections();

    let actual = setup.events(2).await;
    let expected = ["start", "done"];
    assert_eq!(actual, expected);
}

/// The time is enough for a few silent connections, but not for all of them.
#[tokio::test(flavor = "multi_thread")]
async fn a_send_meets_only_one_silent_connection() {
    let setup = Setup::new(Duration::from_secs(10), Duration::from_secs(3)).await;

    setup.network.forget_connections();
    setup.send("hello").await;

    let actual = setup.events(1).await;
    let expected = ["hello"];
    assert_eq!(actual, expected);
}

#[tokio::test(flavor = "multi_thread")]
async fn each_silent_connection_is_replaced_once() {
    let setup = Setup::new(Duration::from_secs(20), Duration::from_secs(5)).await;
    let before = setup.network.opened.load(SeqCst);

    setup.network.forget_connections();
    let mut actual = Vec::new();
    for _ in 0..3 {
        actual.push(setup.read_at_once(MAX_CONNECTIONS).await);
    }

    let expected = [MAX_CONNECTIONS; 3];
    assert_eq!(actual, expected);
    let opened = setup.network.opened.load(SeqCst) - before;
    assert!(opened <= MAX_CONNECTIONS, "{opened} new connections");
}
