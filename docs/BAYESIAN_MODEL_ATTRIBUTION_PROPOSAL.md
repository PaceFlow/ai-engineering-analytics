# Proposal: Bayesian Attribution of Outcomes to Model Choice

**Status:** Draft for team review
**Scope:** Analysis method and prototype plan. This PR adds this document and a standalone Pyro sketch ([`BAYESIAN_MODEL_ATTRIBUTION_SKETCH.py`](BAYESIAN_MODEL_ATTRIBUTION_SKETCH.py)). It makes no changes to the Rust crates, schema, or CLI.

## 1. Summary

Today `vca session`, `delivery`, `quality`, and `cost` compare outcomes by model with raw group averages. Those averages answer "what happened in sessions that used model X", not "what would have changed if I had used model X instead of Y". Model choice is confounded with the task, the harness (Cursor, Claude Code, Codex, OpenCode), the repository, and time. Most models also have too few sessions for their averages to mean much.

This proposal is a **generative, multilevel Bayesian model** fitted to session, commit and task rows. It covers two kinds of change: per-session choices (LLM model, harness) and dated changes (new tools or processes adopted from a given week). Observed outcomes such as cycle time, acceptance, churn and cost are treated as noisy consequences of latent quantities: task difficulty, developer capacity over time, model ability, and the way models get chosen. Delivery roll-ups such as tasks per week are computed from the fitted model by counterfactual simulation. The model borrows the useful ideas from **Marketing Mix Modelling (MMM)**: hierarchical priors, baseline and trend, latent variables, and calibration against experiments. It drops the parts of MMM that only exist because marketing data is aggregated. Alongside it we propose a lightweight **switchback experiment** protocol (rotating the default model on a schedule). That gives us unconfounded estimates to calibrate the model against.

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
| Latent variables | **Latent task difficulty**, **developer capacity** and **model ability**, in the style of item response theory (the method used for fair LLM benchmark comparisons). Tasks worked on with more than one model pin these down. | Essential |
| Spend allocation as a given | An explicit **assignment model**: which model gets picked depends on task difficulty. Modelling that choice is what lets the fit adjust for selection (Section 5.5). | Essential |
| Calibration with lift tests | **Switchback experiments** (Section 7). Their estimates become priors for, or checks on, the observational model. | Essential |
| Adstock (carryover) | Two uses. A **ramp-in curve** for dated changes (a new tool takes weeks to pay off). Delayed outcomes become **censored time-to-event** terms, since we observe the delays directly (cycle time, 14-day churn, 60-day bug window). | Essential (ramp-in) |
| Saturation curves | **Tokens / reasoning effort → useful output**, a genuine diminishing-returns question for `cost`. | Optional |
| Budget optimisation | Later: "which model for which task type at what cost", once effects have trustworthy uncertainty. | Later |

## 5. Proposed model

### 5.1 What we are modelling

We want to estimate the impact of **changes** on delivery outcomes. There are two kinds of change, and the model treats them differently:

| Kind | Examples | How it is assigned | How its effect behaves |
|---|---|---|---|
| **Per-unit choice** | LLM model, harness (Cursor, Claude Code, Codex) | Chosen per session, often depending on the task | Applies to that session and the work it feeds |
| **Dated change** | New tool, review policy, CI change, prompt library | Adopted by some developers from a given week | Ramps in over a few weeks, then holds |

The things we measure are noisy consequences of a few quantities we cannot see directly: how hard the task was, how productive the developer is at the moment, and how good each model is. The model is written as a **generative story**: if we knew those hidden quantities, how would the observed numbers be produced? Fitting it then works backwards from the observed numbers to the hidden ones, including the effects of each change.

### 5.2 Variables

**Latent (inferred):**

| Variable | Index | Meaning |
|---|---|---|
| $a_m \in \mathbb{R}^4$ | model $m$ | **Model ability**, one value per outcome: acceptance, speed, churn, cost. Pooled through family → vendor. |
| $\mu_f$ | family $f$ | Family mean ability; models with few sessions shrink towards it. |
| $\gamma_h \in \mathbb{R}^4$ | harness $h$ | Harness effect, kept separate from the model. |
| $d_k$ | task $k$ | **Task difficulty**. |
| $z_{u,t}$ | developer $u$, week $t$ | **Developer capacity**: a slow random walk (learning, workload, holidays). |
| $\tau_c, \lambda_c$ | change $c$ | **Effect size and ramp-in time** of each dated change. |
| $\pi_m, \kappa_m$ | model $m$ | **Assignment behaviour**: how likely each model is to be picked, and how much that depends on difficulty. |
| $\sigma_\cdot, \phi$ | global | Noise scales and churn overdispersion. |

**Observed (from the `event_*` tables):**

| Variable | Level | Source |
|---|---|---|
| Model $m_i$, harness $h_i$, switchback flag | session | `event_session_*`, experiment schedule |
| Accepted output $y^{acc}_i$ | session | `event_session_quality.accepted_output_flag` |
| Cost $y^{cost}_i$ | session | `event_session_cost.estimated_cost_usd` |
| Churned lines $y^{churn}_i$ of $n_i$ AI lines reaching mainline | session (via commits) | `event_commit_churn`, weighted by `event_commit_session.share_of_ai` |
| Difficulty indicators $w_k$ (prompt words, files or lines touched) | task | `event_session_productivity`, `fact_commit_file_change` |
| Cycle time $T_k$ (first session → merged PR or mainline), right-censored if still open | task | `event_task_session`, `event_task_commit`, `event_commit_pr_outcome` |
| Change adoption $e_{c,u}$ and date $t_c$ | developer | Recorded by the team (new, small table or config file) |

**Derived (not fitted):** weekly throughput (tasks delivered per week), cost per delivered task, and any other roll-up. These are computed from the fitted model by simulation (Section 5.6). That avoids counting the same tasks twice, once as tasks and again as a weekly total.

### 5.3 Generative story

**Model abilities** (one vector per model, partial pooling):

$$
\mu_f \sim \mathcal{N}(0, \sigma_\text{fam}), \qquad a_m \sim \mathcal{N}(\mu_{f(m)}, \sigma_\text{mod}), \qquad \gamma_h \sim \mathcal{N}(0, 0.5)
$$

**Developer capacity** (random walk over weeks):

$$
z_{u,0} \sim \mathcal{N}(0, 0.5), \qquad z_{u,t} = z_{u,t-1} + \epsilon_{u,t}, \quad \epsilon_{u,t} \sim \mathcal{N}(0, \sigma_\text{rw})
$$

**Dated changes** (ramp-in, the MMM adstock analogue):

$$
s_{u,t} = \sum_c e_{c,u}\, \tau_c \left(1 - e^{-(t - t_c)/\lambda_c}\right) \mathbb{1}[t \ge t_c]
$$

**Task difficulty**, seen only through noisy indicators:

$$
d_k \sim \mathcal{N}(0, 1), \qquad w_{k,j} \sim \mathcal{N}(\ell_j d_k, \sigma_{w,j}), \quad \ell_j > 0
$$

**Assignment** (which model gets picked). Outside experiments, harder tasks may get stronger models. In switchback periods the schedule is random and known:

$$
m_i \sim \text{Categorical}\big(\text{softmax}(\pi + \kappa\, d_{k(i)})\big) \quad\text{or}\quad m_i \sim \text{schedule}_i
$$

**Session outcomes**, for session $i$ in task $k$ by developer $u$ in week $t$. Let $\eta_{i,o} = \alpha_o + a_{m_i,o} + \gamma_{h_i,o} + \beta_o d_k$; then:

$$
\begin{aligned}
y^{acc}_i &\sim \text{Bernoulli}\big(\text{logit}^{-1}(\eta_{i,\text{acc}} + w\, z_{u,t})\big) \\
\log y^{cost}_i &\sim \mathcal{N}(\eta_{i,\text{cost}}, \sigma_\text{cost}) \\
y^{churn}_i &\sim \text{BetaBinomial}\big(n_i,\ \phi p_i,\ \phi(1-p_i)\big), \quad p_i = \text{logit}^{-1}(\eta_{i,\text{churn}})
\end{aligned}
$$

**Task cycle time**, driven by the average speed ability of the models used on the task, capacity, and dated changes:

$$
\log T_k \sim \mathcal{N}\Big(\alpha_\text{speed} + \beta_\text{speed}\, d_k - \bar a_{k,\text{speed}} - z_{u,t} - s_{u,t},\ \sigma_T\Big)
$$

Open tasks contribute $P(\log T_k > \log c_k)$, where $c_k$ is how long they have been open so far, rather than being dropped or treated as finished.

Rare outcomes (reverts, post-merge bugs) can be added as further Bernoulli terms on the commit level with the same structure. They will mostly be pulled towards the family mean, which is the intended behaviour.

### 5.4 Plate diagram

Shaded nodes are observed; boxes are plates (repeated structure).

```mermaid
flowchart TB
    subgraph G[global]
        sig["σ_fam, σ_mod, σ_rw, noise scales, φ"]
        assign["π, κ (assignment)"]
    end
    subgraph PF[family f]
        mu["μ_f"]
        subgraph PM[model m]
            am["a_m (ability vector)"]
        end
    end
    subgraph PH[harness h]
        gh["γ_h"]
    end
    subgraph PC[dated change c]
        tc["τ_c, λ_c"]
        ec[["e_c,u, t_c"]]
    end
    subgraph PU[developer u]
        subgraph PT[week t]
            z["z_u,t (capacity)"]
        end
    end
    subgraph PK[task k]
        d["d_k (difficulty)"]
        w[["w_k (indicators)"]]
        T[["T_k (cycle time, censored)"]]
        subgraph PN[session i]
            m[["m_i (model)"]]
            hi[["h_i (harness)"]]
            yacc[["accepted"]]
            ycost[["cost"]]
            ychurn[["churned lines"]]
        end
    end

    sig --> mu --> am
    d --> w
    d --> m
    assign --> m
    m --> yacc & ycost & ychurn & T
    am --> yacc & ycost & ychurn & T
    hi --> yacc & ycost & ychurn
    gh --> yacc & ycost & ychurn
    d --> yacc & ycost & ychurn & T
    z --> yacc & T
    tc --> T
    ec --> T

    classDef obs fill:#d9d9d9,stroke:#555,color:#000
    class w,T,m,hi,yacc,ycost,ychurn,ec obs
```

Read it as "difficulty $d_k$ influences both **which model was picked** and **how the task went**". That arrow pair is the confounding; Section 5.5 explains how the model deals with it.

### 5.5 Why the assignment model matters

Because $m_i$ is modelled as an outcome of $d_k$, observing that someone picked a strong model is itself evidence that the task was hard. The posterior for $d_k$ moves up, and the slower cycle time on that task is explained by difficulty rather than blamed on the model. Raw averages cannot do this.

The adjustment is only as good as the difficulty indicators and the assumption that difficulty is the main reason for choosing a model. Switchback sessions break that link: their $m_i$ does not depend on $d_k$. That is why they give clean information about $a_m$ and a check on everything else (Section 7).

### 5.6 Questions the fitted model answers

Questions about changes are **counterfactual queries**. Each is answered in three steps: keep each task's inferred difficulty and each week's inferred capacity, set the change to a chosen value, and simulate the outcomes again.

- *"If every session in Q3 had used model A instead of B, how would median cycle time change?"* Set $m_i := A$ and then $m_i := B$ for those sessions, and compare simulated $T_k$.
- *"How many more tasks per week would we deliver?"* Count simulated completions per week under each setting.
- *"Did the new review policy help, and how fast did it kick in?"* Read the posterior of $\tau_c$ and $\lambda_c$ directly.
- *"Is model A better than B for hard tasks specifically?"* Run the same query restricted to tasks with high posterior $d_k$ (or add an ability × difficulty interaction).

Every answer is a distribution, reported as a likely range plus $P(\text{A better than B})$.

### 5.7 Pyro sketch and simulation check

[`BAYESIAN_MODEL_ATTRIBUTION_SKETCH.py`](BAYESIAN_MODEL_ATTRIBUTION_SKETCH.py) implements the model above in Pyro. It simulates a data set with known effects, including selection (stronger models picked for harder tasks), one dated change, a switchback period, and censored tasks. It then fits the model with stochastic variational inference.

The simulation has 260 tasks, 643 sessions, 4 models in 2 families, 3 developers over 40 weeks, and one dated change at week 20. Selection is built in: model 3 is preferred for hard tasks and model 0 for easy ones. Here is one run (4,000 SVI steps), comparing model 3 with model 0:

| Effect (model 3 − model 0) | True value | Naive group average | Posterior mean [90% interval] | P(model 3 higher) |
|---|---|---|---|---|
| Acceptance (log-odds) | +0.90 | **−0.17** | +0.73 [+0.37, +1.09] | 1.00 |
| Speed (log cycle time, higher = faster) | +0.40 | — | +0.22 [+0.07, +0.38] | 0.99 |
| Churn (log-odds) | −0.40 | — | −0.26 [−0.35, −0.16] | 0.00 |
| Cost (log) | +0.90 | — | +1.02 [+0.94, +1.09] | 1.00 |
| Dated change effect $\tau$ | +0.30 | — | +0.24 | — |

The selection parameters $\kappa$ were recovered as [−1.10, −0.79, +0.65, +1.16] against true values of [−1.0, −0.5, +0.5, +1.0].

Counterfactual "all sessions on model 3 vs all on model 0": median cycle time ratio 0.82 [0.58, 1.13], and acceptance rate +9.9 points [+1.2, +18.4].

What this shows:

- **The naive comparison gets the direction wrong.** Because model 3 is used on harder tasks, its raw acceptance rate is lower than model 0's. The model correctly finds that model 3 is better.
- **The direction and rough size of every effect are recovered,** including the dated change and how selection works.
- **Some estimates are pulled towards zero, and some intervals are too narrow.** Speed, churn and cost miss their true values slightly. Two causes are expected: partial pooling shrinks estimates on purpose, and variational inference understates uncertainty. That is why real fits should use NUTS, and why Section 8 asks for repeated fake-data recovery across many simulated data sets, not a single run.

The sketch uses variational inference for speed. Real fits should use NUTS (MCMC) or at least be checked against it, because variational inference tends to understate uncertainty.

### 5.8 What is and is not identifiable

- **Model vs harness:** identifiable only because the same models are used in more than one harness. A model used in only one harness is reported as a model-plus-harness combination.
- **Dated change vs capacity drift:** for a single developer, a step change and a quick capacity jump look alike. The random-walk prior is kept smooth so that sharp shifts are attributed to known changes, and that assumption must be stated. With several developers adopting a change at different times, the comparison becomes like a difference-in-differences design and is much more credible.
- **Unobserved reasons for choosing a model** are not adjusted for. Only switchback data removes that bias.
- **Intercept vs abilities:** only differences between models are meaningful, so we report contrasts, never absolute $a_m$.

## 6. Data requirements

The existing `event_*` tables already contain almost everything needed. Two inputs are new: the **dated-change log** (what changed, from which week, for which developers) and the **switchback schedule**. Both can start as small hand-maintained files, so no schema change is required for a prototype.

| Need | Source |
|---|---|
| Model, harness/provider, repo, time | `event_session_*` (`model_name`, `provider`, `repo_key`, `started_at`) |
| Task grouping | `event_task_session` (`task_key`, `attribution_weight`) |
| Session-to-commit links | `event_commit_session` (`share_of_commit`, `share_of_ai`) |
| Commit outcomes | `event_commit_outcome`, `event_commit_churn`, `event_commit_bug_signal`, `event_commit_pr_outcome` |
| Cost | `event_session_cost` |
| Task cycle time | First `event_task_session.started_at` → PR merge (`event_commit_pr_outcome.pr_merged_at`) or mainline arrival (`event_commit_outcome.mainline_reached_at`) |
| Difficulty indicators | `event_session_productivity.user_word_count`, files and lines touched from `fact_commit_file_change` |
| Dated changes | New: hand-maintained change log |

Known data-quality points:

- **Unlabelled models** (for example `cursor/default`, `cursor/(unknown)`) stay as their own "unknown" category. We do not impute which model they were.
- **Model family and vendor** need a small mapping table (for example `gpt-5.2-codex` → family `gpt-5.2` → vendor `openai`). The prototype keeps this in a hand-maintained file.
- **Censoring:** commits younger than the churn or bug window, and tasks not yet merged, must be treated as censored, not as "no churn", "no bug" or "finished".
- **Difficulty indicators must be measured before or independently of the model's work.** Prompt length is fine. Lines finally changed are partly an outcome of the model, so they are a weaker indicator and should be tested in the sensitivity analysis.
- **Task keys:** sessions without a task key cannot contribute to cycle time. Their share is a known coverage gap and should be reported.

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
| 0. Prototype | Extend the Pyro sketch in this PR into a loader for the local SQLite `event_*` tables (read-only), plus the change log and model-family mapping. Fit acceptance, churn and cycle time; keep the fake-data recovery as a regression test. | Outside the Rust crates (for example `analysis/`, not shipped in releases) |
| 1. Switchback pilot | Schedule generator plus a short protocol; 4–6 weeks of data from volunteers. | Team process |
| 2. Full model | All outcomes in Section 5.3, rare-event terms, commit-level attribution, censoring, and calibration from Phase 1. | Prototype repo/notebook |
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
4. Who owns the model-family/vendor mapping and the dated-change log, and which past changes (tools, review policy, CI) should go into the log first?
5. If this works, is the Paceflow backend the right place to run team-level fits, given the privacy model of local-first ingestion?

## 12. References

- Jin, Wang, Sun, Chan, Koehler (2017). *Bayesian Methods for Media Mix Modeling with Carryover and Shape Effects.* Google.
- Chan, Perry (2017). *Challenges and Opportunities in Media Mix Modeling.* Google.
- Google Meridian, PyMC-Marketing, and Meta Robyn: open-source MMM tools; see their documentation on hierarchical priors and lift-test calibration.
- Bojinov, Simchi-Levi, Zhao (2023). *Design and Analysis of Switchback Experiments.* Management Science.
- Gelman, Hill. *Data Analysis Using Regression and Multilevel/Hierarchical Models.* Cambridge University Press.
- Polo et al. (2024). *tinyBenchmarks: evaluating LLMs with fewer examples.* An example of item response theory applied to LLM evaluation.
