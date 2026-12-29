//! Generates `.github/workflows/ci.yml` at the repository root. Change this
//! file and run `cargo test -p ci`; never edit the YAML by hand.

use gh_workflow::*;

/// Installs the official ast-grep release binary. To change the version, also
/// change the checksum: the release page lists it for each file.
const INSTALL_AST_GREP: &str = r#"
curl -fsSL --retry 3 -o "$RUNNER_TEMP/ast-grep.zip" https://github.com/ast-grep/ast-grep/releases/download/0.51.4/app-x86_64-unknown-linux-gnu.zip
echo "d45e3e09868fe7feda84a8d3ea507529c651b5a251e4a39b628a4030180b02e1  $RUNNER_TEMP/ast-grep.zip" | sha256sum --check
sudo unzip -q "$RUNNER_TEMP/ast-grep.zip" ast-grep -d /usr/local/bin
"#;

#[test]
fn main() {
    let test_job = Job::new("test")
        .runs_on("ubuntu-latest")
        .permissions(Permissions::default().contents(Level::Read))
        .add_service(
            "postgres",
            Container::default()
                .image("postgres:latest")
                .env(
                    Env::new("POSTGRES_USER", "app")
                        .add("POSTGRES_PASSWORD", "app")
                        .add("POSTGRES_DB", "app_test"),
                )
                .ports(vec![Port::Name("5432:5432".into())])
                .options("--health-cmd \"pg_isready -h 127.0.0.1 -U app\" --health-interval 2s --health-timeout 3s --health-retries 30"),
        )
        .add_step(Step::new("Checkout Code").uses("actions", "checkout", "v7"))
        .add_step(
            // Not `Step::toolchain()`, which uses v1 of this action.
            Step::new("Setup Rust Toolchain")
                .uses("actions-rust-lang", "setup-rust-toolchain", "v2")
                .add_with(("toolchain", "nightly"))
                .add_with(("components", "clippy, rustfmt"))
                .add_with(("cache", "true")),
        )
        .add_step(Step::new("Cargo formatting").run("cargo +nightly fmt --all -- --check"))
        .add_step(Step::new("Install ast-grep").run(INSTALL_AST_GREP.trim()))
        .add_step(Step::new("ast-grep rules").run("ast-grep test\nast-grep scan"))
        .add_step(
            Step::new("Cargo clippy")
                .run("cargo +nightly clippy --workspace --all-targets -- -D warnings"),
        )
        .add_step(
            Step::new("Install nextest")
                .uses("taiki-e", "install-action", "v2")
                .add_with(("tool", "nextest")),
        )
        .add_step(
            Step::new("Cargo tests")
                .run("cargo nextest run --workspace")
                .add_env((
                    "TEST_DATABASE_URL",
                    "postgres://app:app@localhost:5432/app_test",
                )),
        );

    Workflow::new("ci")
        .on(Event::default()
            .push(Push::default().add_branch("main"))
            .pull_request(PullRequest::default().add_branch("main")))
        .add_job("test", test_job)
        .generate()
        .unwrap();
}
