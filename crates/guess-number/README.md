# Example: guess a number

John De Goes's number guessing game as a durable program. The game is stored in `guess-number.json` in the current directory, so it needs no database.

```bash
cargo run -p guess-number
```

Leave it at any question with Ctrl-C or `kill -9`, and run it again. After about a second it asks the same question, and it still knows your name and the number.

## Two processes

The same game as a service, with the worker in a process of its own. Start each in its own terminal, in any order:

```bash
cargo run -p guess-number --bin guess-number-worker 127.0.0.1:4000 guess-number=http://127.0.0.1:4001/callbacks
cargo run -p guess-number --bin guess-number-service 127.0.0.1:4001 http://127.0.0.1:4000
```

You play in the terminal of the service. It has the rules and the handler, but no store. The worker stores the game in `guess-number.json`, and does not know it: its arguments list the programs and their URLs, and it asks the service what each event leads to.

- **Kill the service** at a question and start it again: it asks the same question.
- **Kill the worker** at a question and start it again: the service asks the same question again.

With Postgres in place of the file, you need no worker of your own: use [`durable-worker`](../durable-worker/README.md).

## Files

| File | What it does |
| --- | --- |
| `src/program.rs` | The rules of the game, without any I/O. |
| `src/handler.rs` | Says messages, asks questions, picks numbers and exits. |
| `src/lib.rs` | What the binaries share. |
| `src/main.rs` | Starts or resumes the game, with its worker, in one process. |
| `src/bin/guess-number-service.rs` | Starts or resumes the game, for a worker in another process. |
| `src/bin/guess-number-worker.rs` | The worker in another process. |
