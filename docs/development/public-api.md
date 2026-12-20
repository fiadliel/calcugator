# Check the Rust public API

Run the [API check](../../tests/public-api/check.py) from the repository
root when you change a public type, method, trait or re-export. It compares
the library with all features enabled against the
[reviewed snapshot](../../tests/public-api/calcugator.txt). It includes
explicit and derived implementations and omits blanket and auto-trait
implementations. Keep testing feature availability and behavior separately.

Use Python 3, rustup and mise. The nightly compiler generates rustdoc
JSON in `target/public-api`. CI uses the following nightly version.

```sh
rustup toolchain install nightly-2026-12-05 --profile minimal
mise x cargo:cargo-public-api@0.53.0 -- python3 tests/public-api/check.py --toolchain nightly-2026-12-05
```

Expect a matching snapshot or a unified diff. For an intentional change,
update the examples, tests and reference first. Append `--update` to the
second command, review the changed lines in the snapshot and run the
check again. Commit the snapshot with the API change.
