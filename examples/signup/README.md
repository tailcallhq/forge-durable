# Example: sign-up

Asks a new user to confirm an email address, reminds them once, and gives up if they never confirm. Mail is printed, not sent.

| File | What it does |
| --- | --- |
| `src/program.rs` | The pure `update`: states, events and commands. |
| `src/handler.rs` | Performs the commands. |
| `src/mailer.rs` | The trait `Mailer`, and one that prints. |
| `src/main.rs` | The settings, the store and the command line. |

## Run it

It needs no database: everything is in `signups.json` in the current directory.

```bash
cargo run -p signup -- request ada@example.com
cargo run -p signup -- worker
```

The worker prints the first mail and, 20 seconds after the request, a reminder. After 60 seconds the sign-up expires. In a second terminal, from the same directory:

```bash
cargo run -p signup -- show ada@example.com
cargo run -p signup -- confirm ada@example.com
```

An address keeps its sign-up. To start over, stop the worker and delete `signups.json`.

## Things to try

- **Look inside.** Open `signups.json` to see the states and the queued tasks.
- **Crash.** Kill the worker with `kill -9` before the reminder, and start it again: the reminder still comes.
- **Scale.** Start several workers. They share the work.
- **Fail.** Request `ada@bounce.example`. Its mail fails three times, and the sign-up ends as `Undeliverable`.
