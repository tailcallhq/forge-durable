//! Keeps the code in the README at the root the same as this example.

use pretty_assertions::assert_eq;

#[test]
fn the_readme_shows_this_example() {
    let readme = include_str!("../../../README.md");
    let sources = [
        include_str!("../src/program.rs"),
        include_str!("../src/handler.rs"),
        include_str!("../src/main.rs"),
    ];
    let blocks: Vec<_> = readme.split("```rust\n").skip(1).collect();
    assert_eq!(blocks.len(), 3);
    for block in blocks {
        let code = block.split("```").next().unwrap();
        let is_current = sources.iter().any(|source| source.contains(code));
        assert!(
            is_current,
            "copy this from crates/example-guess-number again:\n{code}"
        );
    }
}
