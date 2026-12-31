# Example: a reminder on a schedule

Reminds you to stretch every two seconds, by the cron expression `*/2 * * * * *`. The reminders are stored in `reminder.json` in the current directory, so it needs no database.

```bash
cargo run -p example-reminder
```

Stop it with Ctrl-C or `kill -9`, and run it again. It goes on with the number after the last one. However long it was stopped, it shows one overdue reminder at once and then follows the schedule again.

| File | What it does |
| --- | --- |
| `src/program.rs` | Decides when the next reminder comes, without any I/O. |
| `src/handler.rs` | Shows a reminder. |
| `src/main.rs` | Sets the schedule, and starts or resumes the reminders. |

`Cmd::at_next` runs a command once, at the next time of the schedule. Each reminder leads to the next one, because `update` returns the command again. So all of these are ordinary code in `update`:

- To stop, return no command.
- To let users choose their schedule, keep the `Schedule` in the state instead of in the program.
- To do something else after a failure, handle `Event::Missed` differently.
