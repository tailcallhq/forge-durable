# Example: guess a number

John De Goes's number guessing game as a durable program. The game is stored in `guess-number.json` in the current directory, so it needs no database.

```bash
cargo run -p guess-number
```

Leave it at any question with Ctrl-C or `kill -9`, and run it again. After about a second it asks the same question, and it still knows your name and the number.

| File | What it does |
| --- | --- |
| `src/program.rs` | The rules of the game, without any I/O. |
| `src/handler.rs` | Starts the game, says messages, asks questions and picks numbers. |
| `src/main.rs` | Runs the game until it is over. |
