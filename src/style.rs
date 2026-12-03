//! Terminal colour for the messages pgmg prints and embeds in errors.
//!
//! With the `cli` feature this is `owo_colors::OwoColorize`. Without it the
//! same method names exist but return the value unchanged, so library code
//! can write `"x".red().bold()` once and a consumer built without `cli`
//! gets plain text, with no colour crate in its build and no ANSI escapes
//! in its logs.

#[cfg(feature = "cli")]
pub use owo_colors::OwoColorize as Colorize;

#[cfg(not(feature = "cli"))]
pub trait Colorize {
    fn red(&self) -> &Self { self }
    fn green(&self) -> &Self { self }
    fn yellow(&self) -> &Self { self }
    fn blue(&self) -> &Self { self }
    fn cyan(&self) -> &Self { self }
    fn magenta(&self) -> &Self { self }
    fn bright_black(&self) -> &Self { self }
    fn bright_blue(&self) -> &Self { self }
    fn dimmed(&self) -> &Self { self }
    fn bold(&self) -> &Self { self }
    fn italic(&self) -> &Self { self }
}

#[cfg(not(feature = "cli"))]
impl<T: ?Sized> Colorize for T {}
