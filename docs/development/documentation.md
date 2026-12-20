# Write Calcugator documentation

Help the reader do the thing they came here to do. Choose one purpose for the
page, put the useful part first, and stop when you've met that need.

Use [Diátaxis](https://diataxis.fr/) for structure and the
[Google developer documentation style guide](https://developers.google.com/style)
for language and formatting. These conventions apply to guides, READMEs,
contributor docs, and public Rust API documentation.

## Choose the page's job

| Type | Reader's question | Include | Leave elsewhere |
| --- | --- | --- | --- |
| Tutorial | "Can you help me learn this?" | One guided path, complete setup, working checkpoints. | Alternatives and exhaustive options. |
| How-to guide | "How do I get this done?" | Starting conditions, direct steps, a success check. | A lesson on every API used. |
| Reference | "What does this accept or return?" | Exact names, defaults, types, limits, and edge cases. | A walkthrough of an application. |
| Explanation | "Why does this work this way?" | Context, relationships, and useful tradeoffs. | Setup commands and option catalogs. |

Keep user pages under `docs/tutorials/`, `docs/how-to/`, `docs/reference/`, or
`docs/explanation/`. Contributor workflows and store internals belong in
`docs/development/`. Add pages to the relevant section of the [documentation index](../README.md).

A README helps readers choose their next step. Introduce the crate or example,
show its smallest useful starting point, and link to details. Don't turn it
into a second manual. Keep historical measurements and investigation notes
out of the current instructions.

## Sound like a helpful colleague

Address the reader as "you." Use active voice, familiar words, and natural
contractions: "you'll," "don't," and "isn't" are fine. Keep the tone friendly
and direct, without slang, jokes, or sales claims.

| Instead of… | Write… |
| --- | --- |
| "The configuration must be supplied by the user." | "Set the namespace in `RedisConfig`." |
| "It is important to note that the client is shared." | "Share one client across requests." |
| "This section will demonstrate how to utilize grants." | "Use a grant to limit session spending." |
| "Simply add the following dependency." | "Add the dependency to `Cargo.toml`." |

Explain an unfamiliar term when the reader first needs it. Keep exact API names
in code font, and use the same term for the same concept throughout.

## Make the page easy to scan

- Lead with the outcome and starting conditions.
- Keep paragraphs to one idea. Split a paragraph when the reader needs to pause
  or make a different decision.
- Use numbered steps when order matters and bullets for parallel choices.
- Use a table to compare options or look up several properties.
- Use sentence case for titles and headings. Name sections after the task or
  concept, not "Overview" or "Introduction."
- Use descriptive links: "quota reference," rather than "click here."
- Put conditions before instructions: "If you use Redis, enable `redis`."
- Move detailed contracts to reference and rationale to explanation. Link to
  them where a reader might need more.

A list should reduce effort, not turn every sentence into a bullet. Keep short,
connected prose when it explains a relationship more clearly.

## Make examples usable

State where commands run, which files to create or replace, and which terminal
must stay open. Use fenced blocks with language labels and no shell prompt
characters. Show expected output separately.

For tutorials, show complete files when asking readers to replace them. Keep
one working path and name the previous lesson. When a meter changes, update
limits, dispatch maxima, and usage reports together.

Keep copyable examples free of rustdoc hidden `#` lines; GitHub displays those
lines literally. Existing isolated doctests may need fixture setup, but don't
add hidden setup to a file readers must paste. Don't mark broken examples
`ignore` to bypass validation.

Match code, feature, and package names exactly. State defaults separately from
example choices. Label experimental behavior where it affects the task. Avoid
unverified performance claims.

State toolchain, feature, and service prerequisites in the README. Mention
any generated-code prerequisites if they apply. For unpublished API
references, give a local `cargo doc` command and label source links as source.

## Before you finish

Read the prose aloud. Cut anything that repeats the heading or tells readers
what they're about to read. Check the page against its job in the table above.
Then [test the documentation](test-documentation.md): check links and run the
smallest set of snippet and behavior checks that covers your changes.
