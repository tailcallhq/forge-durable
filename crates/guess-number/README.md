# Example: guess a number

John De Goes's number guessing game as a durable program. The game is stored in `guess-number.json` in the current directory, so it needs no database.

```bash
cargo run -p guess-number
```

Leave it at any question with Ctrl-C or `kill -9`, and run it again. After about a second it asks the same question, and it still knows your name and the number.

## Two processes

The same game, with the worker in a process of its own. Start both in the same directory, each in its own terminal, in any order:

```bash
cargo run -p guess-number --bin guess-number-service
cargo run -p guess-number --bin guess-number-worker
```

You play in the terminal of the service. The worker does not know the game. It finds the address of the service in `guess-number.json`, and calls it over HTTP for each command.

- **Kill the service** at a question and start it again: it asks the same question. It listens on another port now, and the worker finds it.
- **Kill the worker** at a question and answer it: the service stores the answer, and the game goes on when a worker is back.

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
