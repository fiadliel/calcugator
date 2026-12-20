# Test documentation changes

Run checks from the repository root with Rust 1.100 or later. Choose the
smallest check that covers your change.

| Change | Check |
| --- | --- |
| Link or heading | Follow the relative path from the linking file and check the destination heading. |
| Rust example | Run the doctests below. |
| Public API links | Build the [local API reference](../README.md#reference) and check for rustdoc warnings. |
| Command or expected output | Run the command from the stated directory and compare the result. |
| Backend behavior | Run the relevant [store check](quota.md) or [agent session example](../how-to/agent-session.md). |

## Run the Rust examples

```sh
cargo test --locked --all-features --doc
```

Expect all doctests to pass. The [crate source](../../src/lib.rs) includes
the README, the multi-payer guide and the quota reference during doctests.
When you add a page with Rust examples, include it there too. Keep each
example in one place. Use `no_run` for code that needs a live service.

Doctests can use the crate's development dependencies. If you change setup
instructions, also check the example in a fresh application with only the
listed dependencies. Keep performance probes separate from documentation
checks. Report any checks you couldn't run.
