# VCA Vision Demo — Build Rules

**Status:** binding for every change under `vision-demo/`
**Source:** `docs/VISION.md` on `loop-task-session-rework-with-jev` (draft, November 2026)
**Owner:** QA / demo track

This demo proves one sentence from the vision:

> **VCA shows whether changes to your AI coding setup are making delivery faster, cheaper and better, and which change caused it.**

It does so with **real data from this repository's git history**, not mock data. Every rule below exists to keep that claim honest in front of an audience.

---

## 1. Scope

| In scope | Out of scope |
|---|---|
| Task grouping from git evidence (merged PRs, issue IDs in branch names) | Changes to the Rust CLI under `src/` or `crates/` |
| Setup-change events from the git history of skill and instruction files | Collecting usage automatically from every machine (each engineer shares an export; section 7) |
| Work classification (feature, defect, chore, rework, unclassified) | Multica, Linear or GitHub API calls |
| AI tokens and cost per task, from shared usage exports | |
| Delivery metrics: cycle time, throughput, mix | A/B experiment view (Phase 3) |
| A static, shareable HTML client report | Hosted dashboards or uploads |

Anything out of scope that appears on the report must be labelled **"Not measured in this demo"**. It is never filled with sample numbers.

---

## 2. Non-negotiable data rules

These rules map one-to-one to Goal 5 of the vision ("attribute changes honestly").

- **R1. Evidence or nothing.** Every task, label and event must point to the commit, branch or file that proves it. If no evidence exists, the item is reported as **unlinked** or **unclassified**. The tool never guesses.
- **R2. Unknown is a value.** A metric that cannot be computed is shown as `unknown` with the reason. It is never shown as `0`, and it is never left out quietly.
- **R3. No real data mixed with samples.** The report contains only values derived from git. No mock rows, no illustrative numbers.
- **R4. Small samples are flagged.** A before/after comparison with fewer than **5 tasks on either side** is marked **Insufficient evidence** and shows no direction (no "improved" or "regressed").
- **R5. Ranges, not points.** Every before/after difference shows an 80% bootstrap interval (2,000 resamples, fixed seed). If the interval crosses zero, the verdict is **No clear change**.
- **R6. Confounders are flagged.** Two or more setup changes landing within **14 days** of each other are marked **Confounded**. The report does not credit either change on its own.
- **R7. Correlation is not causation.** The report never says a change "caused" a result. Allowed words: *followed by*, *coincided with*, *no clear change*, *insufficient evidence*.
- **R8. Deterministic output.** The same git history must produce a byte-identical `data.json`. No wall-clock time, no unseeded randomness, no dictionary-order surprises.

---

## 3. Definitions

### 3.1 Task
A unit of delivered work, identified in this order of precedence:

| Evidence | Task ID | Start | End |
|---|---|---|---|
| Merge commit `Merge pull request #N from <org>/<branch>` on the mainline | `PR #N` | Earliest author date of the commits merged in | Merge commit date |
| Merge commit `Merge branch '<branch>'` on the mainline (no PR) | `branch <name>` | Earliest author date of the commits merged in | Merge commit date |
| Squash commit whose subject ends in `(#N)` | `PR #N` | `unknown` (squash removes the history) | Commit date |
| Neither | — (commit is **unlinked**) | — | — |

An issue ID (`PAC-123`) found in the branch name is stored as the task's linked issue. It is never invented from the commit text alone.

### 3.2 Setup change
A mainline commit that adds, edits or removes any of these paths:

`AGENTS.md`, `CLAUDE.md`, `LEARNINGS.md`, `.claude/**`, `.cursor/rules/**`, `.cursorrules`, `.codex/**`, `**/SKILL.md`, `skills/**`, `.github/copilot-instructions.md`, `.mcp.json`, `.githooks/**`

Each event records: commit, date, files, lines added and removed, and subject.

### 3.3 Work class
The first rule that matches wins. The rule that fired is stored as evidence.

| Order | Signal | Class |
|---|---|---|
| 1 | Subject starts with `Revert` or contains `revert` | rework |
| 2 | Conventional prefix `fix`, or branch prefix `fix/`, `hotfix/`, `bug/` | defect |
| 3 | Conventional prefix `feat`, or branch prefix `feat/`, `feature/` | feature |
| 4 | Conventional prefix `chore`, `ci`, `docs`, `build`, `refactor`, `style`, `test`, `perf`, or a matching branch prefix | chore |
| 5 | First word is `fix`, `fixes` or `fixed` | defect |
| 6 | First word is `add`, `show`, `support`, `introduce`, `implement`, `enable` | feature |
| 7 | First word is `document`, `update`, `bump`, `release`, `rename`, `move`, `drop`, `remove`, `apply`, `clean` | chore |
| — | No rule matched | unclassified |

Merge commits are never classified on their own; the task takes the class of its branch, or of the majority of its commits.

---

## 4. Metrics

| Metric | Definition | Unit |
|---|---|---|
| Cycle time | Task end − task start | days, median |
| Throughput | Tasks merged per ISO week | tasks / week |
| Work mix | Share of mainline commits per class per ISO week | % |
| Task coverage | Mainline commits that belong to a task ÷ all mainline commits | % |
| Classification coverage | Commits with a class other than unclassified ÷ all commits | % |
| Before/after window | 42 days on each side of a setup change | — |

Medians, not means. Cycle times are skewed, and one stuck PR must not move the headline.

The task merged in a setup change's own commit delivered that change, so it counts on neither side of it. When time per task gets longer but at least 25% more tasks finish per week (or shorter with at least 20% fewer), the verdict is shown as mixed news, not as good or bad.

---

## 5. Report rules

- **R9. Finding first.** Every section heading states what the data shows, generated from the data. If the data shows nothing, the heading says so.
- **R10. Visual, not terminal.** The report must be readable by a non-technical client (use case 2). No commit hashes in headings, no jargon without a one-line explanation.
- **R11. Markers on every timeline.** Every time-based chart draws a marker at each setup change.
- **R12. Coverage is visible.** The share of work that is linked and classified is shown on the first screen. A report with 30% coverage must look like one.
- **R13. Self-contained.** One HTML file. Data is embedded inline. No network requests, no CDN, no fonts that fail offline.
- **R14. Works everywhere.** Readable at 400px, 720px and desktop widths, in light and dark themes.
- **R15. Values are text.** All data is inserted with `textContent` or escaped. Commit subjects are untrusted input.

---

## 6. Engineering rules

- **R16. Standard library only.** `extract.py` uses Python 3.10+ and `git`. No pip installs.
- **R17. Read-only.** The extractor never writes to the repository, never fetches, and never changes branches.
- **R18. One command.** `python vision-demo/extract.py --ref <ref>` produces `vision-demo/dist/data.json`. The VCA website (`vision-demo/app`) runs the same analysis live.
- **R19. Nothing generated is committed.** `vision-demo/dist/` stays out of git.
- **R20. Every rule is testable.** Classification and task-grouping rules have unit tests in `vision-demo/test_extract.py`, run with `python -m unittest`.

---

## 7. AI usage and cost

Usage comes from each engineer's own machine, never from someone else's. The data in a report covers only the people who shared an export.

- **R21. Numbers only.** A usage export (`vca-usage-export/1`) holds tokens, cost, model, last-active date and commit matches. It never exports prompts, responses, code, file paths, emails or device ids. Session ids are hashed. The database is opened read-only.
- **R22. Cost follows the code.** A session's cost is split across the mainline commits it wrote, in proportion to `share_of_ai` (the share of that session's AI-written lines that landed in the commit). If a session's shares add up to more than 1, they are scaled down to 1, so no cost is counted twice. A task's cost is the sum over its commits.
- **R23. Unspent is not zero.** Cost that never reached the mainline (exploration, abandoned work, other branches) counts in the total but in no task. A task with no matching session shows **no record**, never `$0`: it may have used AI on a machine that didn't share data.
- **R24. Unknown cost stays unknown.** If any session behind a task has no cost, the task's cost is marked incomplete (`+`) and left out of the median.
- **R25. No synthetic usage in a shared report.** Test exports live only in unit tests or throwaway folders.

### Team usage

The VCA website reads AI usage straight from the agents on the user's own computer. Team-wide usage, merged from several machines with `--usage` files, is not part of the website; Paceflow covers that.

---

## 8. Acceptance checklist (run before every demo)

- [ ] `python -m unittest discover vision-demo` passes
- [ ] Running the extractor twice gives the same `data.json` hash (R8)
- [ ] Every task in the ledger links to a PR number or a merge commit (R1)
- [ ] No `0` appears where the true value is unknown (R2)
- [ ] Every before/after row shows n on both sides, an interval and a verdict (R4, R5)
- [ ] Overlapping setup changes are marked Confounded (R6)
- [ ] The words "caused" and "because of" do not appear in the report (R7)
- [ ] The report opens offline, at 400px wide, in dark mode, without console errors (R13, R14)

---

## 9. Demo script (5 minutes)

1. **The question (30s).** "We changed our AI setup. Did delivery get better?" Show the vision sentence.
2. **The evidence (60s).** Open the report. Point at coverage: how much work we can actually link to tasks today. This is the Multica fragmentation problem in one number.
3. **The timeline (90s).** Walk the main chart. Each marker is a real `AGENTS.md` or skill change, taken from git.
4. **The honesty (90s).** Open the before/after table. Show one Insufficient evidence row and one Confounded row. "This is the tool refusing to lie to you."
5. **What's next (30s).** Phase 1: join sessions and cost to these tasks. Phase 2: this exact report in a client repo.
