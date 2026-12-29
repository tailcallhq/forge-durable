use durable::{Cmd, Failure, Program};
use serde::{Deserialize, Serialize};

/// The agent loop: call the model, run the tool it asks for, and call it again with the
/// result, until it answers.
pub struct Agent;

/// The state of an agent is its conversation, and every event is the next message.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Message {
    User(String),
    ToolCall(ToolCall),
    ToolResult(String),
    Answer(String),
    Failed(String),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum ToolCall {
    ReadFile { path: String },
    WriteFile { path: String, content: String },
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
pub enum Command {
    CallModel(Vec<Message>),
    RunTool(ToolCall),
}

impl Program for Agent {
    type State = Vec<Message>;
    type Event = Message;
    type Command = Command;

    fn name(&self) -> &str {
        "agent-loop"
    }

    fn update(&self, message: Message, mut chat: Vec<Message>) -> (Cmd<Command>, Vec<Message>) {
        // The program was started again: the agent goes on where it was.
        if matches!(message, Message::User(_)) && !chat.is_empty() {
            return (Cmd::none(), chat);
        }
        chat.push(message.clone());
        let cmd = match message {
            Message::User(_) | Message::ToolResult(_) => Cmd::run(Command::CallModel(chat.clone())),
            Message::ToolCall(call) => Cmd::run(Command::RunTool(call)),
            Message::Answer(_) | Message::Failed(_) => Cmd::none(),
        };
        (cmd, chat)
    }

    fn failed(&self, _: Command, failure: Failure) -> Message {
        Message::Failed(format!("{failure:?}"))
    }
}

pub fn is_finished(chat: &[Message]) -> bool {
    matches!(chat.last(), Some(Message::Answer(_) | Message::Failed(_)))
}

#[cfg(test)]
mod tests {
    use pretty_assertions::assert_eq;

    use super::*;

    #[test]
    fn calls_the_model_and_tools_in_turns_until_the_answer() {
        let call = ToolCall::ReadFile { path: "a".into() };
        let messages = [
            Message::User("Read a".into()),
            Message::ToolCall(call.clone()),
            Message::ToolResult("b".into()),
            Message::Answer("It says b".into()),
        ];
        let expected = [
            Cmd::run(Command::CallModel(messages[..1].to_vec())),
            Cmd::run(Command::RunTool(call)),
            Cmd::run(Command::CallModel(messages[..3].to_vec())),
            Cmd::none(),
        ];

        let mut chat = Vec::new();
        for (message, expected) in messages.iter().zip(expected) {
            assert!(!is_finished(&chat));
            let (cmd, next) = Agent.update(message.clone(), chat);
            assert_eq!(cmd, expected);
            chat = next;
        }
        assert_eq!(chat, messages);
        assert!(is_finished(&chat));
    }

    #[test]
    fn starting_again_does_not_restart_an_agent() {
        let chat = vec![Message::User("Read a".into())];
        let resumed = Agent.update(chat[0].clone(), chat.clone());
        assert_eq!(resumed, (Cmd::none(), chat));
    }
}
