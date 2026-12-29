use durable::{Cmd, Failure, Program};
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
    Deciding {
        name: String,
    },
    Over,
}

#[derive(Debug, Clone)]
pub enum Event {
    Started,
    Answered(String),
    Picked(u32),
    Left,
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
pub enum Command {
    Ask(String),
    PickNumber,
}

impl Program for GuessNumber {
    type State = Game;
    type Event = Event;
    type Command = Command;

    fn name(&self) -> &str {
        "guess-number"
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
                let question = format!("{result}\nDo you want to continue, {name}? (y/n)");
                (ask(question), Game::Deciding { name })
            }
            (Event::Answered(answer), Game::Deciding { name }) => match answer.as_str() {
                "y" => (Cmd::run(Command::PickNumber), Game::Picking { name }),
                "n" => (Cmd::none(), Game::Over),
                _ => (ask("Please answer y or n:"), Game::Deciding { name }),
            },
            (Event::Left, _) => (Cmd::none(), Game::Over),
            // Such as a start while a game is running: it goes on where it was.
            (_, game) => (Cmd::none(), game),
        }
    }

    fn failed(&self, _: Command, _: Failure) -> Event {
        Event::Left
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
            let question = format!("{result}\nDo you want to continue, Ada? (y/n)");
            let expected = (ask(question), Game::Deciding { name: name.clone() });
            assert_eq!(answer(guess, guessing()), expected);
        }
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
        assert_eq!(answer("n", deciding()), (Cmd::none(), Game::Over));
        let again = ask("Please answer y or n:");
        assert_eq!(answer("maybe", deciding()), (again, deciding()));
    }

    #[test]
    fn starting_again_does_not_restart_a_running_game() {
        let resumed = GuessNumber.update(Event::Started, guessing());
        assert_eq!(resumed, (Cmd::none(), guessing()));
    }
}
