# Project conventions

This is an open-source project. Write everything that ends up in the
repository or in public-facing places in **English**:

- commit messages
- pull request titles and descriptions
- code comments
- documentation and `.md` files
- identifiers, log messages, and user-facing strings

(Conversational replies to the maintainer may be in their language, but
anything committed or published must be English.)

## Python code style

Linting is done with [ruff](https://docs.astral.sh/ruff/). The configuration
lives in each component's `pyproject.toml` (`agent`, `server`, `e2e_tests`).
Run `make lint` (or `make check`) to lint the whole repository.

- Maximum line length is 150 characters.
- Keep two blank lines between the import block and the code that follows it
  (enforced via ruff's isort `lines-after-imports`).
- Prefer `from X import Y` over `import X` where it reads naturally. This is a
  convention only; ruff has no rule for it.

# Commit messages

Commit messages follow [Conventional Commits](https://www.conventionalcommits.org/en/v1.0.0/):

```
<type>(<scope>): <description>

[optional body]

[optional footer(s)]
```

This is a convention only; no tool enforces it yet.

## Type

- `feat`: a new feature
- `fix`: a bug fix
- `docs`: documentation only
- `refactor`: a code change that neither fixes a bug nor adds a feature
- `perf`: a performance improvement
- `test`: adding or fixing tests
- `build`: build system, packaging, dependencies, container images
- `ci`: CI configuration (`.github/workflows`)
- `revert`: reverting an earlier commit
- `chore`: other maintenance that does not touch source or tests

## Scope

The scope is optional and names the affected part of the repository:

| Scope | Covers |
|---|---|
| `agent` | `agent/` |
| `server` | `server/` |
| `e2e` | `e2e_tests/` |
| `dashboard` | `grafana/` |
| `protocol` | the agent-server wire protocol and `Protocol.md` |
| `metrics` | OpenTelemetry metrics in the agent and server |
| `logging` | log output and log configuration in the agent and server |

Prefer the topic scopes (`protocol`, `metrics`, `logging`) when the change is
about that topic, even if it touches both `agent` and `server`. Otherwise,
when a change touches two components, list both separated by a comma without
a space (`fix(agent,server): ...`). Omit the scope when the change spans more
than that or the whole repository.

## Description

The description is in the imperative mood, has no trailing period and starts
with a lowercase letter unless it begins with an acronym or identifier, e.g.
`fix(server): accept a TLS key without a password`.

## Breaking changes

A breaking change (a protocol, configuration or CLI change that is not
backwards compatible) is marked with `!` after the type/scope
(`feat(protocol)!: ...`). Always also add a `BREAKING CHANGE:` footer that
describes the change and how to migrate, even though the specification makes
it optional when `!` is used.

## Pull request titles

Pull request titles use the same format, because a squash merge uses the pull
request title as the commit subject (the repository's "Default commit message"
for squash merging is set to the pull request title).

# Pull requests

When a PR is not based on `main` but on another PR's branch (a stacked PR),
flag this at the very top of the PR description with a blockquote in this
exact format:

> **Stacked on #N.** The base of this PR is `<base-branch>`, so the diff
> shows only the changes specific to this PR. Merge #N first, then this can
> be retargeted to `main`.

Replace `#N` with the parent PR's number and `<base-branch>` with its head
branch, and set the PR base accordingly (`gh pr create --base <base-branch>`).
Use this one style consistently; do not invent per-PR variants.

# Known issues

[KNOWN_ISSUES.md](KNOWN_ISSUES.md) lists known problems that are not fixed yet
and behaviour that is intentional. Read it before a code review and do not
report what it already covers. When you decide not to fix a review finding,
add it there.

# Agent workflow

When you finish a coherent unit of work (a task, or a change you would
commit), launch a background subagent to review your changes. It runs in
the background so it does not block; report its findings in a follow-up
message once it completes.
