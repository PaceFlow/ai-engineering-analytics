<!--
DRAFT. Replaces the "## Commit & Pull Request Guidelines" section of AGENTS.md.
Every coding agent (Claude Code, Codex, Cursor, Multica) reads AGENTS.md, so these rules apply to agent work automatically.
-->

## Branches, Commits & Pull Requests

These rules let VCA group work into tasks and classify it. Follow them exactly; CI checks them.

### Branch names
Format: `<type>/<ISSUE-ID>-<short-description>`, lower case, words separated by hyphens.

- `type` is one of `feat`, `fix`, `chore`, `docs`, `refactor`, `perf`, `test`, `ci`.
- `ISSUE-ID` is the Linear issue key, such as `PAC-712`. Take it from the issue you were assigned or the task you were given.
- Examples: `feat/PAC-712-task-grouping`, `fix/PAC-698-windows-sync-console`.
- If you work in a branch or worktree with a generated name (such as `claude/keen-mccarthy-4505f4`), rename it with `git branch -m <new-name>` before the first commit.
- If no issue exists and the change is trivial, use `chore/no-issue-<short-description>`. For anything larger, stop and ask for an issue instead of inventing an ID.

### Commit messages
Format: `<type>(<optional scope>): <short imperative summary>`

- `type` is one of the branch types above, or `revert`.
- `scope` is the area changed, such as `ingest`, `sync`, `analytics` or `db`.
- The summary is lower case, imperative, and under 72 characters: `fix(sync): hide console window on Windows`, not `Fixed the windows thing.`
- One logical change per commit. Keep commits narrowly scoped.

### Pull requests
- The PR title follows the commit message format, because squash merges turn it into the commit message.
- The description explains the user-visible or analytics-impacting change, notes schema or command changes, links the Linear issue, and includes example CLI output when behaviour changes.
