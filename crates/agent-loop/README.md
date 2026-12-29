# Example: an agent loop

Four agents that run at the same time. Each one calls a model, runs the tool the model asks for, and calls it again with the result, until the model answers. The model is a mock, so it needs no API key.

```bash
cargo run -p agent-loop
```

The agents write to `agent-loop-files/` and keep their conversations in `agent-loop.json`, both in the current directory. Stop them with Ctrl-C or `kill -9` and run it again: they go on where they were. Delete `agent-loop.json` to start over.

| File | What it does |
| --- | --- |
| `src/program.rs` | The loop, without any I/O. |
| `src/model.rs` | The mock model. |
| `src/handler.rs` | Calls the model, and reads and writes files. |
| `src/main.rs` | Starts or resumes the four agents. |
