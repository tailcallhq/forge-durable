//! Generates `.github/workflows/ci.yml` at the repository root. Change this
//! file and run `cargo test -p ci`; never edit the YAML by hand.

use gh_workflow::*;
use serde_json::json;

/// Installs the official ast-grep release binary. To change the version, also
/// change the checksum: the release page lists it for each file.
const INSTALL_AST_GREP: &str = r#"
curl -fsSL --retry 3 -o "$RUNNER_TEMP/ast-grep.zip" https://github.com/ast-grep/ast-grep/releases/download/0.51.4/app-x86_64-unknown-linux-gnu.zip
echo "d45e3e09868fe7feda84a8d3ea507529c651b5a251e4a39b628a4030180b02e1  $RUNNER_TEMP/ast-grep.zip" | sha256sum --check
sudo unzip -q "$RUNNER_TEMP/ast-grep.zip" ast-grep -d /usr/local/bin
"#;

/// Jobs that share the checks of `formal/check-all`, so that the longest of them
/// takes only a few minutes.
const FORMAL_PARTS: usize = 4;

/// Says whether a pull request changes the models, the code that they follow, or
/// this workflow. Its checkout is the merge commit, so `HEAD^1` is the base.
const FORMAL_CHANGES: &str = r#"
run=true
if [ "$GITHUB_EVENT_NAME" = pull_request ]; then
  files=$(git diff --name-only HEAD^1 HEAD)
  grep -qE '^(formal/|crates/(durable|durable-postgres)/(src|sql|migrations)/|crates/ci/|\.github/workflows/)' <<<"$files" || run=false
fi
echo "run=$run" | tee -a "$GITHUB_OUTPUT"
"#;

/// The jobs before it may be skipped, but only if there is nothing to check.
const FORMAL_RESULT: &str = r#"
echo "changes: $CHANGES, run: $RUN, checks: $CHECKS"
case "$CHANGES $RUN $CHECKS" in
  "success true success" | "success false skipped") ;;
  *) exit 1 ;;
esac
"#;

fn formal_job(name: &str) -> Job {
    Job::new(name)
        .runs_on("ubuntu-latest")
        .permissions(Permissions::default().contents(Level::Read))
}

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

    let formal_changes = formal_job("formal changes")
        .add_output("run", "${{ steps.changes.outputs.run }}")
        .add_step(
            Step::new("Checkout Code")
                .uses("actions", "checkout", "v7")
                .add_with(("fetch-depth", "2")),
        )
        .add_step(
            Step::new("Look for changes to check")
                .run(FORMAL_CHANGES.trim())
                .id("changes"),
        );

    let parts: Vec<usize> = (1..=FORMAL_PARTS).collect();
    let formal_checks = formal_job(&format!("formal ${{{{ matrix.part }}}}/{FORMAL_PARTS}"))
        .add_needs("formal_changes")
        .cond(Expression::new(
            "needs.formal_changes.outputs.run == 'true'",
        ))
        .timeout_minutes(20u32)
        .strategy(Strategy {
            matrix: Some(json!({ "part": parts })),
            fail_fast: Some(json!(false)),
            max_parallel: None,
        })
        .add_step(Step::new("Checkout Code").uses("actions", "checkout", "v7"))
        .add_step(
            // `formal/tlc` verifies the checksum, also of a cached file.
            Step::new("Cache TLC")
                .uses("actions", "cache", "v6")
                .add_with(("path", "formal/.cache/tla2tools-*.jar"))
                .add_with(("key", "tlc-${{ hashFiles('formal/tlc') }}")),
        )
        .add_step(Step::new("TLA+ checks").run(format!(
            "formal/check-all ${{{{ matrix.part }}}}/{FORMAL_PARTS}"
        )));

    // Always reports a result, so it can be a required check.
    let formal = formal_job("formal")
        .add_needs("formal_changes")
        .add_needs("formal_checks")
        .cond(Expression::new("always()"))
        .add_step(
            Step::new("Result of the TLA+ checks")
                .run(FORMAL_RESULT.trim())
                .add_env(("CHANGES", "${{ needs.formal_changes.result }}"))
                .add_env(("RUN", "${{ needs.formal_changes.outputs.run }}"))
                .add_env(("CHECKS", "${{ needs.formal_checks.result }}")),
        );

    Workflow::new("ci")
        .on(Event::default()
            .push(Push::default().add_branch("main"))
            .pull_request(PullRequest::default().add_branch("main")))
        .add_job("test", test_job)
        .add_job("formal_changes", formal_changes)
        .add_job("formal_checks", formal_checks)
        .add_job("formal", formal)
        .generate()
        .unwrap();
}
