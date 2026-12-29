use std::convert::Infallible;
use std::io;
use std::path::{Component, Path, PathBuf};

use durable::{Handler, Task};
use tokio::fs;

use crate::model::MockModel;
use crate::program::{Agent, Command, Message, ToolCall};

pub struct AgentHandler {
    pub model: MockModel,
    /// The tools reach only the files in this directory.
    pub files: PathBuf,
}

impl Handler<Agent> for AgentHandler {
    /// The mock never fails. Return the error of a real model, and the worker tries again.
    type Error = Infallible;

    async fn handle(&self, task: Task<Command>) -> Result<Option<Message>, Infallible> {
        let message = match task.command {
            Command::CallModel(chat) => self.model.reply(&chat).await,
            // The model gets to see an error too, so that it can try something else.
            Command::RunTool(call) => Message::ToolResult(
                self.run_tool(call)
                    .await
                    .unwrap_or_else(|error| format!("Error: {error}")),
            ),
        };
        println!("{}: {message:?}", task.instance.id.as_str());
        Ok(Some(message))
    }
}

impl AgentHandler {
    /// Can run twice after a crash, which is safe: both tools are idempotent.
    async fn run_tool(&self, call: ToolCall) -> io::Result<String> {
        match call {
            ToolCall::ReadFile { path } => fs::read_to_string(self.resolve(&path)?).await,
            ToolCall::WriteFile { path, content } => {
                let file = self.resolve(&path)?;
                fs::create_dir_all(&self.files).await?;
                fs::write(file, content).await?;
                Ok(format!("Wrote {path}"))
            }
        }
    }

    fn resolve(&self, path: &str) -> io::Result<PathBuf> {
        let mut parts = Path::new(path).components();
        match (parts.next(), parts.next()) {
            (Some(Component::Normal(name)), None) => Ok(self.files.join(name)),
            _ => Err(io::Error::other("the path must be a plain file name")),
        }
    }
}

#[cfg(test)]
mod tests {
    use pretty_assertions::assert_eq;

    use super::*;

    #[tokio::test]
    async fn tools_write_and_read_only_their_own_files() {
        let dir = tempfile::tempdir().unwrap();
        let files = dir.path().join("files");
        let model = MockModel;
        let handler = AgentHandler { model, files };
        let write = |path: &str| ToolCall::WriteFile {
            path: path.into(),
            content: "hello".into(),
        };

        handler.run_tool(write("a.txt")).await.unwrap();
        let path = "a.txt".into();
        let read = handler.run_tool(ToolCall::ReadFile { path }).await;
        assert_eq!(read.unwrap(), "hello");

        for path in ["../a.txt", "/a.txt", "..", ""] {
            assert!(handler.run_tool(write(path)).await.is_err(), "{path:?}");
        }
        assert!(!dir.path().join("a.txt").exists());
    }
}
