# Proposal: Bayesian Attribution of Outcomes to Model Choice

**Status:** Draft for team review
**Scope:** Analysis method and prototype plan. No code, schema, or CLI changes are proposed in this PR.

## 1. Summary

Today `vca session`, `delivery`, `quality`, and `cost` compare outcomes by model with raw group averages. Those averages answer "what happened in sessions that used model X", not "what would have changed if I had used model X instead of Y". Model choice is confounded with the task, the harness (Cursor, Claude Code, Codex, OpenCode), the repository, and time. Most models also have too few sessions for their averages to mean much.

This proposal is a **multilevel (hierarchical) Bayesian model** fitted to session and commit rows. It borrows the useful ideas from **Marketing Mix Modelling (MMM)**: hierarchical priors, baseline and trend, latent variables, and calibration against experiments. It drops the parts of MMM that only exist because marketing data is aggregated. Alongside it we propose a lightweight **switchback experiment** protocol (rotating the default model on a schedule). That gives us unconfounded estimates to calibrate the model against.

The output is a statement like:

> "Net of harness, repo, task difficulty and time trend, there is an 87% probability that model A produces less 14-day churn than model B; the likely difference is 2–9 percentage points."

## 2. The problem

We want to know whether switching models improves the metrics we already collect. With the current reports, that is hard to defend:

| Issue | Why it matters |
|---|---|
| **Selection by task** | People choose stronger models for harder work, so a strong model can look worse on raw averages. |
| **Model is entangled with harness** | `cursor/*`, `claude/*` and `codex/*` differ in tooling and workflow, not only in the model. |
| **Model is entangled with time** | New models arrive while the developer's skill, the repo's maturity and the tooling all change. |
| **Sparse data per model** | A typical single-developer history has hundreds of sessions spread over dozens of model labels. Most labels have fewer than 20 sessions. |
| **Rare key outcomes** | Reverts and post-merge bug signals each happen in about 1% of commits or fewer. Per-model rates of those are not estimable from raw counts. |
| **Uncertain attribution** | Commit-to-session matching is probabilistic (`share_of_commit`, `share_of_ai`), not exact. |

As an illustration of scale, a real local history used to scope this proposal had roughly 700 sessions, about 50 distinct model labels (3 of them with more than 30 sessions), about 3,000 commits, reverts in the single digits, and a few dozen bug signals. About 22% of AI-added lines that reached mainline were removed within 14 days, so churn is a much richer signal than reverts.

## 3. Why MMM, and why not MMM as-is

MMM estimates how much each marketing channel contributed to sales, from weekly spend per channel and weekly sales. The structure of our problem is similar: several "channels" (models), a noisy business outcome, confounding, and delayed effects. So its ideas transfer.

MMM's core setup does **not** transfer:

- **MMM works with aggregates because it has no choice.** Marketers cannot see which ad caused which sale. We can: every session has a model label, and commits are linked to sessions. Rolling our data up into weekly time series would throw away our strongest signal.
- **Channel saturation (Hill curves) is about spend levels.** Model choice is a discrete choice per session, not a spend level. Saturation only applies to one narrow question (Section 4).
- **MMM is known to be poorly identified.** Correlated channels and spend set by planners make effects hard to separate. Industry MMM tools (Google Meridian, PyMC-Marketing, Meta Robyn) all recommend calibrating against lift experiments for this reason. We should adopt that remedy from the start.

## 4. What we borrow from MMM

| MMM concept | Our version | Priority |
|---|---|---|
| Hierarchical priors across channels and regions | Partial pooling: **model → model family → vendor**, with **harness** as a separate effect. Sparse models borrow strength from their family instead of reporting noisy raw rates. | Essential |
| Baseline, trend, seasonality | A smooth **time trend** (random walk or Gaussian process over weeks) for developer learning, repo maturity and tooling drift. Without it, newer models get credit for the developer getting better. | Essential |
| Latent variables | **Latent task difficulty** and **model ability**, in the style of item response theory (the method used for fair LLM benchmark comparisons). Tasks worked on with more than one model pin these down. | Essential |
| Calibration with lift tests | **Switchback experiments** (Section 7). Their estimates become priors for, or checks on, the observational model. | Essential |
| Adstock (carryover) | Mostly replaced by **time-to-event outcomes** with censoring, since we observe the delays directly (14-day churn, 60-day bug window, reverts). One true carryover term remains: a bad session may degrade the next session in the same repo. | Optional |
| Saturation curves | **Tokens / reasoning effort → useful output**, a genuine diminishing-returns question for `cost`. | Optional |
| Budget optimisation | Later: "which model for which task type at what cost", once effects have trustworthy uncertainty. | Later |

## 5. Proposed model

### 5.1 Units and outcomes

Two levels of observation, sharing the same model, family and harness effects:

**Session level** (from `event_session_quality`, `event_session_productivity`, `event_session_cost`, `event_task_session`):

| Outcome | Likelihood |
|---|---|
| `accepted_output_flag` | Bernoulli (logit) |
| `debug_loop_flag` | Bernoulli (logit) |
| `minutes_to_first_accepted_change` | Log-normal, right-censored when no change was accepted |
| `estimated_cost_usd` / `total_tokens` | Log-normal or gamma |
| `session_commit_within_4h_flag` | Bernoulli (logit); strongly harness-dependent, interpret with care |

**Commit level** (from `event_commit_session`, `event_commit_churn`, `event_commit_outcome`, `event_commit_bug_signal`, `event_commit_pr_outcome`):

| Outcome | Likelihood |
|---|---|
| Churned lines out of AI lines reaching mainline | Beta-binomial |
| `reverted_later_flag`, `bug_after_merge_flag` | Bernoulli with strong pooling; reported as "not distinguishable" unless the data says otherwise |
| `pr_merged_flag` | Bernoulli (logit) |

Commit-level rows are attributed to sessions using `share_of_ai` as weights (or, in a later version, as a latent attribution with measurement error).

### 5.2 Linear predictor

For session $i$ using model $m$, in harness $h$, repo $r$, task $k$, week $t$:

$$
\eta_i = \alpha + \beta_m + \gamma_h + \rho_r + \delta_k + f(t) + X_i\theta
$$

with partial pooling

$$
\beta_m \sim \mathcal{N}(\mu_{\text{family}(m)}, \sigma_\text{model}),\quad
\mu_f \sim \mathcal{N}(\nu_{\text{vendor}(f)}, \sigma_\text{family}),\quad
\nu_v \sim \mathcal{N}(0, \sigma_\text{vendor})
$$

- $\beta_m$: the quantity we care about, the **model effect**.
- $\gamma_h$: harness effect, so Cursor vs Claude Code differences are not credited to the model.
- $\rho_r$: repository effect.
- $\delta_k \sim \mathcal{N}(0, \sigma_\text{task})$: **latent task difficulty**, identified by tasks that used more than one model and by repeated sessions per task. Sessions without a task key get a pooled "no task" term.
- $f(t)$: smooth time trend (Gaussian random walk over ISO weeks).
- $X_i$: observed session covariates, such as `user_word_count` (log) and user turn count as a rough proxy for scope. Covariates that are **consequences** of the model choice (accepted lines, tokens) must not be included when estimating total effects.

An optional extension is an ability × difficulty interaction (models differ more on hard tasks), as in two-parameter item response theory.

### 5.3 Reporting the result

For each pair of models and each outcome we report:

- the posterior distribution of the difference on the natural scale (percentage points, minutes, dollars);
- $P(\text{A better than B})$;
- a **"not distinguishable"** label when the 90% interval spans zero. That is the honest answer for most rare outcomes.

Raw group averages remain available. This adds an adjusted view next to them and does not replace them.

## 6. Data requirements

The existing `event_*` tables already contain the needed columns. No schema change is required for a prototype.

| Need | Source |
|---|---|
| Model, harness/provider, repo, time | `event_session_*` (`model_name`, `provider`, `repo_key`, `started_at`) |
| Task grouping | `event_task_session` (`task_key`, `attribution_weight`) |
| Session-to-commit links | `event_commit_session` (`share_of_commit`, `share_of_ai`) |
| Commit outcomes | `event_commit_outcome`, `event_commit_churn`, `event_commit_bug_signal`, `event_commit_pr_outcome` |
| Cost | `event_session_cost` |

Known data-quality points:

- **Unlabelled models** (for example `cursor/default`, `cursor/(unknown)`) stay as their own "unknown" category. We do not impute which model they were.
- **Model family and vendor** need a small mapping table (for example `gpt-5.2-codex` → family `gpt-5.2` → vendor `openai`). The prototype keeps this in a hand-maintained file.
- **Censoring:** commits younger than the churn or bug window must be treated as censored, not as "no churn" / "no bug".

## 7. Switchback experiments

The observational model reduces confounding, but it cannot remove selection on things we do not observe. The cheapest unconfounded data comes from **switchback experiments**:

1. Pick 2–3 candidate models in the **same harness** (so the harness effect is held fixed).
2. Generate a randomised schedule that sets the **default** model per day (or per half-week), balanced across weekdays.
3. The developer uses the scheduled default unless there is a clear reason not to. Overrides are recorded and analysed as "intent to treat".
4. Run for 3–6 weeks, depending on session volume.

How the results are used:

- **As a check:** the observational model's prediction for the experiment periods should agree with the experimental estimate. If it does not, the observational model is missing a confounder.
- **As calibration:** experimental estimates enter the observational model as informative priors on $\beta_m$ for those models. This is the same "calibrate MMM with lift tests" approach that Meridian and PyMC-Marketing use.

Rough sizing: detecting a 10-point difference in accepted-output rate at a baseline around 75% needs on the order of 300 sessions per arm without adjustment. Session-level covariates and the hierarchical structure reduce that, but a single developer should expect experiments to settle **large** differences and only narrow the uncertainty on smaller ones. With team-level data in Paceflow, the same protocol becomes much stronger.

## 8. Validation

Before anyone trusts a number from this model:

1. **Fake-data recovery:** simulate data with known model effects, including selection by task difficulty, and confirm the fit recovers them while raw averages do not.
2. **Posterior predictive checks** per outcome, per harness, and per period.
3. **Leave-future-out checks:** fit on data up to week $t$ and predict week $t+1$ to $t+4$.
4. **Agreement with switchback estimates** (Section 7).
5. **Sensitivity analysis:** refit with and without the task-difficulty term, the time trend, and the family pooling, and report how much the conclusions move.

## 9. Implementation plan

| Phase | Deliverable | Where |
|---|---|---|
| 0. Prototype | Python notebook (PyMC or NumPyro) that reads the local SQLite `event_*` tables read-only and fits the session-level model for `accepted_output_flag` and churn. Includes fake-data recovery. | Outside the Rust crates (for example `analysis/`, not shipped in releases) |
| 1. Switchback pilot | Schedule generator plus a short protocol; 4–6 weeks of data from volunteers. | Team process |
| 2. Full model | All outcomes in Section 5.1, commit-level attribution, censoring, and calibration from Phase 1. | Prototype repo/notebook |
| 3. Productise (if justified) | Run the fit where multi-user data lives (Paceflow backend) and surface posterior summaries in reports. The Rust CLI would read precomputed results, not run MCMC. | Paceflow backend + CLI |

Phase 0 needs no changes to the Rust code. `vca event-stream` (NDJSON) or a direct read-only SQLite connection is enough.

Rust has no mature probabilistic programming library, so we propose not fitting these models inside the CLI. If a lighter in-CLI estimate is wanted later, a closed-form approximation (empirical-Bayes shrinkage of per-model rates) could ship separately.

## 10. Risks and limitations

- **Unobserved selection.** Without switchback data, adjusted estimates can still be biased by the reason a model was chosen. We should say so on every report that shows them.
- **Single-developer data is thin.** Results describe how models work *for that developer*. Pooling across Paceflow users (with a per-developer effect) is where the method pays off.
- **Model drift under one label.** Vendors update models without renaming them. The time trend partly absorbs this, but not fully.
- **Metric validity.** Churn, acceptance and commit-within-4h are proxies for value. Better modelling does not make a proxy a better proxy.
- **Complexity cost.** A Bayesian model is harder to explain than a group average. Reports must present results in plain terms (probability A beats B, likely range) and keep the raw averages visible.

## 11. Questions for reviewers

1. Which 2–3 outcomes matter most for the first prototype? (Proposed: accepted output, 14-day churn, cost per accepted line.)
2. Are we willing to run a switchback pilot, and with which models and harness?
3. Should the prototype live in this repository (unshipped `analysis/` folder) or in a separate one?
4. Who owns the model-family/vendor mapping as new models appear?
5. If this works, is the Paceflow backend the right place to run team-level fits, given the privacy model of local-first ingestion?

## 12. References

- Jin, Wang, Sun, Chan, Koehler (2017). *Bayesian Methods for Media Mix Modeling with Carryover and Shape Effects.* Google.
- Chan, Perry (2017). *Challenges and Opportunities in Media Mix Modeling.* Google.
- Google Meridian, PyMC-Marketing, and Meta Robyn: open-source MMM tools; see their documentation on hierarchical priors and lift-test calibration.
- Bojinov, Simchi-Levi, Zhao (2023). *Design and Analysis of Switchback Experiments.* Management Science.
- Gelman, Hill. *Data Analysis Using Regression and Multilevel/Hierarchical Models.* Cambridge University Press.
- Polo et al. (2024). *tinyBenchmarks: evaluating LLMs with fewer examples.* An example of item response theory applied to LLM evaluation.
