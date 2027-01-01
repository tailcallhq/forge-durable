//! Keeps the code in the README at the root the same as this example.

use pretty_assertions::assert_eq;

const README: &str = include_str!("../../../README.md");

const SOURCES: [&str; 3] = [
    include_str!("../src/program.rs"),
    include_str!("../src/handler.rs"),
    include_str!("../src/main.rs"),
];

/// The Rust code in the README.
fn blocks() -> Vec<&'static str> {
    let blocks = README.split("```rust\n").skip(1);
    blocks.map(|b| b.split("```").next().unwrap()).collect()
}

#[test]
fn the_readme_shows_three_parts_of_this_example() {
    let actual = blocks().len();

    let expected = 3;
    assert_eq!(actual, expected);
}

/// If it fails, copy the blocks that it prints from this example again.
#[test]
fn the_readme_shows_the_current_code() {
    let is_current = |block: &&str| SOURCES.iter().any(|source| source.contains(block));

    let actual: Vec<_> = blocks().into_iter().filter(|b| !is_current(b)).collect();

    let expected = Vec::<&str>::new();
    assert_eq!(actual, expected);
}
