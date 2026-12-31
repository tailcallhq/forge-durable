# Example: guess a number

John De Goes's number guessing game as a durable program. The game is stored in `guess-number.json` in the current directory, so it needs no database.

```bash
cargo run -p example-guess-number
```

Leave it at any question with Ctrl-C or `kill -9`, and run it again. After about a second it asks the same question, and it still knows your name and the number.

| File | What it does |
| --- | --- |
| `src/program.rs` | The rules of the game, without any I/O. |
| `src/handler.rs` | Says messages, asks questions, picks numbers and exits. |
| `src/main.rs` | Starts or resumes the game. |
