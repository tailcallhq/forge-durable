//! Keeps the program in README.md the same as the example, which CI compiles.

#[test]
fn readme_shows_the_example() {
    let readme = include_str!("../../../README.md");
    let example = include_str!("../examples/orders.rs");
    assert!(
        readme.contains(&format!("```rust\n{example}```")),
        "copy crates/durable/examples/orders.rs into README.md"
    );
}
