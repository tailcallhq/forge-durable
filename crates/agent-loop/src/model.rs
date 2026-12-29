use std::time::Duration;

use tokio::time::sleep;

use crate::program::{Message, ToolCall};

/// Stands in for an LLM. It writes a file, reads it back and then answers.
pub struct MockModel;

impl MockModel {
    pub const LATENCY: Duration = Duration::from_millis(500);

    /// Like a real model, it remembers nothing and gets the whole conversation.
    pub async fn reply(&self, chat: &[Message]) -> Message {
        sleep(Self::LATENCY).await;
        let topic = match chat.first() {
            Some(Message::User(prompt)) => prompt.rsplit(' ').next().unwrap_or_default(),
            _ => "nothing",
        };
        let path = format!("{topic}.txt");
        match chat {
            [.., Message::ToolCall(ToolCall::WriteFile { .. }), _] => {
                Message::ToolCall(ToolCall::ReadFile { path })
            }
            [
                ..,
                Message::ToolCall(ToolCall::ReadFile { .. }),
                Message::ToolResult(text),
            ] => Message::Answer(format!("{path} says: {text}")),
            _ => {
                let content = format!("All about {topic}.");
                Message::ToolCall(ToolCall::WriteFile { path, content })
            }
        }
    }
}
