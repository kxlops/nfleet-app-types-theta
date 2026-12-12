# Contributing

Pull requests and issues are welcome.

## License of contributions

This repository is under the [Apache License 2.0](LICENSE). By opening a pull request you offer your
contribution under the same license (section 5 of the license).

## Before you open a pull request

- `make test` passes: the public check, the version check and every type's tests.
- If a type's content changes, its `version` in `manifest.yaml` is raised and `CHANGELOG.md` has a
  section `## <type> <version>` with the notes. A published version is never changed.
- A new type has tests under `types/<name>/tests/`.

## Python

Where a script runs decides what it may import:

- `runtime/` runs inside the app's container, with the Python of the type's pinned image. It imports
  only what that image holds: the type's README names the Python version and anything beyond the
  standard library. The tests run on your computer, where more is installed, so a type's tests
  check its runtime imports.
- `tools/` runs on the controller: the standard library and PyYAML.
- `tests/` runs with `python3` and PyYAML. CI runs Python 3.12.

## Captured data

Tests are built on what the real program printed or answered, not on guessed output. When you add a
capture:

- Take it from the real program and keep its form exactly: the same fields, order and formats.
- Replace every value that leads to a person, an account or a computer with a made-up value of the
  same form: names and ids of users and accounts, keys, wallet addresses and transaction hashes,
  host names, addresses, machine ids, the sizes and versions of the computer, and totals that can be
  looked up elsewhere (credit, balances, counts).
- Say in `tests/fixtures/README.md` where the capture comes from and what was replaced.
- Never commit a key, a password or a token, not even an expired one.

`make test` fails on values of a private shape (e-mail and computer addresses, home folders, long
hexadecimal ids, UUIDs, keys, tokens). A value of such a shape that is public by nature goes into
`tools/public-allow.txt` with its reason.
