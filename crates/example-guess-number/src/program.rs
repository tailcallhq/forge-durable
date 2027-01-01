use durable::{Cmd, Failure, Program, ProgramId};
use serde::{Deserialize, Serialize};

pub struct GuessNumber;

#[derive(Debug, Default, PartialEq, Serialize, Deserialize)]
pub enum Game {
    #[default]
    New,
    Naming,
    Picking {
        name: String,
    },
    Guessing {
        name: String,
        number: u32,
    },
    Telling {
        name: String,
    },
    Deciding {
        name: String,
    },
    Leaving,
    Over,
}

#[derive(Debug, Clone)]
pub enum Event {
    Started,
    Said,
    Answered(String),
    Picked(u32),
    Left,
    Exited,
    Resumed,
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
pub enum Command {
    Say(String),
    Ask(String),
    PickNumber,
    Exit,
}

impl Program for GuessNumber {
    type State = Game;
    type Event = Event;
    type Command = Command;

    fn id(&self) -> ProgramId {
        ProgramId::new("guess-number".into()).expect("the id is valid")
    }

    fn update(&self, event: Event, game: Game) -> (Cmd<Command>, Game) {
        match (event, game) {
            (Event::Started, Game::New | Game::Over) => (ask("What is your name?"), Game::Naming),
            (Event::Answered(name), Game::Naming) => {
                (Cmd::run(Command::PickNumber), Game::Picking { name })
            }
            (Event::Picked(number), Game::Picking { name }) => (
                ask(format!("Dear {name}, please guess a number from 1 to 5:")),
                Game::Guessing { name, number },
            ),
            (Event::Answered(guess), Game::Guessing { name, number }) => {
                let result = match guess.parse::<u32>() {
                    Ok(guess) if number == guess => format!("You guessed right, {name}!"),
                    Ok(_) => format!("You guessed wrong, {name}! The number was: {number}"),
                    Err(_) => {
                        let again = ask("That is not a number. Please guess again:");
                        return (again, Game::Guessing { name, number });
                    }
                };
                (Cmd::run(Command::Say(result)), Game::Telling { name })
            }
            (Event::Said, Game::Telling { name }) => (
                ask(format!("Do you want to continue, {name}? (y/n)")),
                Game::Deciding { name },
            ),
            (Event::Answered(answer), Game::Deciding { name }) => match answer.as_str() {
                "y" => (Cmd::run(Command::PickNumber), Game::Picking { name }),
                "n" => (Cmd::run(Command::Exit), Game::Leaving),
                _ => (ask("Please answer y or n:"), Game::Deciding { name }),
            },
            (Event::Left, _) => (Cmd::run(Command::Exit), Game::Leaving),
            (Event::Exited, Game::Leaving) => (Cmd::none(), Game::Over),
            // Such as a start while a game is running: it goes on where it was.
            (_, game) => (Cmd::none(), game),
        }
    }

    fn failed(&self, _: Command, _: Failure) -> Event {
        Event::Left
    }

    fn resumed(&self) -> Event {
        Event::Resumed
    }
}

fn ask(question: impl Into<String>) -> Cmd<Command> {
    Cmd::run(Command::Ask(question.into()))
}

#[cfg(test)]
mod tests {
    use pretty_assertions::assert_eq;

    use super::*;

    fn guessing() -> Game {
        let name = "Ada".into();
        Game::Guessing { name, number: 3 }
    }

    fn telling() -> Game {
        Game::Telling { name: "Ada".into() }
    }

    fn deciding() -> Game {
        Game::Deciding { name: "Ada".into() }
    }

    fn answer(answer: &str) -> Event {
        Event::Answered(answer.into())
    }

    fn say(text: &str) -> Cmd<Command> {
        Cmd::run(Command::Say(text.into()))
    }

    #[test]
    fn tells_that_the_guess_was_right() {
        let setup = guessing();

        let actual = GuessNumber.update(answer("3"), setup);

        let expected = (say("You guessed right, Ada!"), telling());
        assert_eq!(actual, expected);
    }

    #[test]
    fn tells_the_number_if_the_guess_was_wrong() {
        let setup = guessing();

        let actual = GuessNumber.update(answer("4"), setup);

        let expected = (say("You guessed wrong, Ada! The number was: 3"), telling());
        assert_eq!(actual, expected);
    }

    #[test]
    fn asks_again_for_the_same_number_after_nonsense() {
        let setup = guessing();

        let actual = GuessNumber.update(answer("three"), setup);

        let expected = (ask("That is not a number. Please guess again:"), guessing());
        assert_eq!(actual, expected);
    }

    #[test]
    fn asks_to_continue_once_the_result_is_said() {
        let setup = telling();

        let actual = GuessNumber.update(Event::Said, setup);

        let expected = (ask("Do you want to continue, Ada? (y/n)"), deciding());
        assert_eq!(actual, expected);
    }

    #[test]
    fn picks_another_number_on_yes() {
        let setup = deciding();

        let actual = GuessNumber.update(answer("y"), setup);

        let expected = (
            Cmd::run(Command::PickNumber),
            Game::Picking { name: "Ada".into() },
        );
        assert_eq!(actual, expected);
    }

    #[test]
    fn exits_on_no() {
        let setup = deciding();

        let actual = GuessNumber.update(answer("n"), setup);

        let expected = (Cmd::run(Command::Exit), Game::Leaving);
        assert_eq!(actual, expected);
    }

    #[test]
    fn asks_again_whether_to_continue_after_nonsense() {
        let setup = deciding();

        let actual = GuessNumber.update(answer("maybe"), setup);

        let expected = (ask("Please answer y or n:"), deciding());
        assert_eq!(actual, expected);
    }

    #[test]
    fn exits_when_the_player_leaves() {
        let setup = guessing();

        let actual = GuessNumber.update(Event::Left, setup);

        let expected = (Cmd::run(Command::Exit), Game::Leaving);
        assert_eq!(actual, expected);
    }

    #[test]
    fn is_over_after_the_exit() {
        let setup = Game::Leaving;

        let actual = GuessNumber.update(Event::Exited, setup);

        let expected = (Cmd::none(), Game::Over);
        assert_eq!(actual, expected);
    }

    #[test]
    fn starting_again_does_not_restart_a_running_game() {
        let setup = guessing();

        let actual = GuessNumber.update(Event::Started, setup);

        let expected = (Cmd::none(), guessing());
        assert_eq!(actual, expected);
    }
}
