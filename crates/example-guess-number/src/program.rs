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

    fn answer(answer: &str, game: Game) -> (Cmd<Command>, Game) {
        GuessNumber.update(Event::Answered(answer.into()), game)
    }

    #[test]
    fn tells_whether_the_guess_was_right() {
        let name = String::from("Ada");
        for (guess, result) in [
            ("3", "You guessed right, Ada!"),
            ("4", "You guessed wrong, Ada! The number was: 3"),
        ] {
            let say = Cmd::run(Command::Say(result.into()));
            let telling = Game::Telling { name: name.clone() };
            assert_eq!(answer(guess, guessing()), (say, telling));
        }
    }

    #[test]
    fn asks_to_continue_once_the_result_is_said() {
        let telling = Game::Telling { name: "Ada".into() };
        let deciding = Game::Deciding { name: "Ada".into() };
        let question = ask("Do you want to continue, Ada? (y/n)");
        assert_eq!(
            GuessNumber.update(Event::Said, telling),
            (question, deciding)
        );
    }

    #[test]
    fn asks_again_for_the_same_number_after_nonsense() {
        let again = ask("That is not a number. Please guess again:");
        assert_eq!(answer("three", guessing()), (again, guessing()));
    }

    #[test]
    fn continues_only_on_request() {
        let deciding = || Game::Deciding { name: "Ada".into() };
        let picking = Game::Picking { name: "Ada".into() };
        let pick = Cmd::run(Command::PickNumber);
        assert_eq!(answer("y", deciding()), (pick, picking));
        let exit = Cmd::run(Command::Exit);
        assert_eq!(answer("n", deciding()), (exit, Game::Leaving));
        let again = ask("Please answer y or n:");
        assert_eq!(answer("maybe", deciding()), (again, deciding()));
    }

    #[test]
    fn is_over_once_the_player_has_left() {
        let exit = Cmd::run(Command::Exit);
        let left = GuessNumber.update(Event::Left, guessing());
        assert_eq!(left, (exit, Game::Leaving));
        let over = GuessNumber.update(Event::Exited, Game::Leaving);
        assert_eq!(over, (Cmd::none(), Game::Over));
    }

    #[test]
    fn starting_again_does_not_restart_a_running_game() {
        let resumed = GuessNumber.update(Event::Started, guessing());
        assert_eq!(resumed, (Cmd::none(), guessing()));
    }
}
