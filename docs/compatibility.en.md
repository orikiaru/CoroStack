# Versions and compatibility

[简体中文](compatibility.md) | English

The first verified pair was [Starter c779376](https://github.com/orikiaru/CoroStack-Starter/commit/c7793760103c7abcad44a7931fb90c20ce214b38) and [CoroStack e96d374](https://github.com/orikiaru/CoroStack/commit/e96d374b0b90ad598483ba38f2b9b1103ec90373). The submodule gitlink in the Starter commit pins the framework revision and is the source of truth. This pair demonstrates historical reproduction. For new projects, use the framework commit currently recorded by Starter and the license of the version used.

## Inspect and upgrade

Run `git ls-tree HEAD CoroStack` in Starter to inspect the recorded framework commit. For upgrades, prefer a validated Starter commit, run `git submodule update --init --recursive`, then rebuild and run the Starter tests. To upgrade the framework yourself, change the submodule pointer on a separate branch, rebuild and test, and record the results.

## Reproduce an older version separately

These commands leave existing working directories untouched.

```sh
git clone --no-checkout https://github.com/orikiaru/CoroStack-Starter.git CoroStack-Starter-old
cd CoroStack-Starter-old
git switch --detach c779376
git submodule update --init --recursive
```

Follow that version’s README to build and test in a clean build directory. To roll back to another version, substitute its validated commit.

## Version scheme and compatibility

During pre-release, the intended scheme is `v0.MINOR.PATCH`, for example `v0.1.0`. Increment MINOR for new capabilities or breaking changes and PATCH for backward-compatible fixes. Breaking changes need migration instructions. Before a framework release, verify the test results and record breaking changes.

Check source compatibility against the changes and build results. Binary ABI compatibility is not promised, so rebuild the application and its dependencies. Cross-version RPC protocols and database schema migrations require separate checks, tests, and migration or rollback plans.

## Automated tests

- The framework’s [Starter workflow](../.github/workflows/starter.yml) uses Starter `c779376` with the CoroStack revision under test and runs default-configuration end-to-end tests on Windows and Linux in both `mt` and `st` modes.
- [Starter](https://github.com/orikiaru/CoroStack-Starter) tests its own pinned submodule revision using the default configuration.
