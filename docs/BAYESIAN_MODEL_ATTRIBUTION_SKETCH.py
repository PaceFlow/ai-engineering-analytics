"""Generative model sketch for attributing outcomes to model choice and process changes.

Simulates data with known effects (including selection: stronger models are
picked for harder tasks), fits the Pyro model with SVI, and compares the
recovered effects with naive group averages and with the truth.

Run:  python docs/BAYESIAN_MODEL_ATTRIBUTION_SKETCH.py   (about 10 minutes on a laptop CPU)
Needs: torch, pyro-ppl (tested with torch 2.15 CPU, pyro-ppl 1.9)
"""

import math

import pyro
import pyro.distributions as dist
import torch
from pyro.infer import SVI, Predictive, Trace_ELBO
from pyro.infer.autoguide import AutoDiagonalNormal

# Outcome dimensions carried by every "ability" vector.
ACC, SPEED, CHURN, COST = 0, 1, 2, 3
O = 4


# --------------------------------------------------------------------------
# Synthetic data with known ground truth
# --------------------------------------------------------------------------
def simulate(seed=0, U=3, T=40, K=260):
    g = torch.Generator().manual_seed(seed)
    randn = lambda *s: torch.randn(*s, generator=g)
    rand = lambda *s: torch.rand(*s, generator=g)

    M, F, H = 4, 2, 2
    family = torch.tensor([0, 0, 1, 1])
    truth = {
        # rows: models, cols: ACC, SPEED, CHURN, COST
        "ability": torch.tensor(
            [
                [0.0, 0.0, 0.0, 0.0],
                [0.2, 0.1, -0.1, 0.1],
                [0.5, 0.2, -0.2, 0.5],
                [0.9, 0.4, -0.4, 0.9],
            ]
        ),
        "kappa": torch.tensor([-1.0, -0.5, 0.5, 1.0]),  # selection on difficulty
        "tau": 0.3,  # process change: speeds up cycle time from week 20
        "change_week": 20,
        "ramp": 3.0,
    }

    # Developer capacity: slow random walk (learning, noise).
    z = (0.3 * randn(U, 1) + torch.cumsum(0.05 * randn(U, T), dim=1))

    task_dev = torch.randint(0, U, (K,), generator=g)
    task_week = torch.randint(0, T, (K,), generator=g)
    d = randn(K)  # latent difficulty
    words = 0.8 * d + 0.6 * randn(K)  # noisy indicators of difficulty
    files = 0.6 * d + 0.7 * randn(K)

    n_sess = 1 + torch.poisson(torch.full((K,), 1.5), generator=g).long()
    sess_task = torch.repeat_interleave(torch.arange(K), n_sess)
    N = len(sess_task)
    dk = d[sess_task]
    sess_dev, sess_week = task_dev[sess_task], task_week[sess_task]
    # Switchback: developer 0, last 10 weeks, model assigned uniformly at random.
    switchback = (sess_dev == 0) & (sess_week >= T - 10)
    logits = truth["kappa"] * dk[:, None]
    logits[switchback] = 0.0
    m = torch.distributions.Categorical(logits=logits).sample()
    h = (rand(N) < 0.5).long()

    a = truth["ability"][m]
    zi = z[sess_dev, sess_week]
    acc = torch.bernoulli(torch.sigmoid(1.0 + a[:, ACC] + 0.3 * h - 0.8 * dk + zi), generator=g)
    log_cost = a[:, COST] + 0.5 * dk + 0.4 * randn(N)
    lines = torch.randint(20, 200, (N,), generator=g).float()
    p_churn = torch.sigmoid(-1.3 + a[:, CHURN] + 0.4 * dk)
    churn = dist.BetaBinomial(20 * p_churn, 20 * (1 - p_churn), total_count=lines).sample()

    speed_k = torch.zeros(K).index_add_(0, sess_task, a[:, SPEED]) / n_sess
    weeks_since = (task_week - truth["change_week"]).clamp(min=0).float()
    shift = truth["tau"] * (1 - torch.exp(-weeks_since / truth["ramp"]))
    shift = shift * (task_week >= truth["change_week"])
    log_ct = 1.5 + 0.7 * d - speed_k - z[task_dev, task_week] - shift + 0.4 * randn(K)
    # Tasks started near the end are still open: right-censored.
    limit = torch.log(((T - task_week) * 7.0).clamp(min=1.0))
    censored = log_ct > limit
    log_ct_obs = torch.where(censored, limit, log_ct)

    data = dict(
        M=M, F=F, H=H, U=U, T=T, K=K, N=N, family=family,
        task_dev=task_dev, task_week=task_week, words=words, files=files,
        sess_task=sess_task, n_sess=n_sess.float(), m=m, h=h, switchback=switchback,
        acc=acc, log_cost=log_cost, lines=lines, churn=churn,
        log_ct=log_ct_obs, censored=censored,
        # One known process change (C=1), adopted by all developers at week 20.
        change_week=torch.tensor([20.0]), exposed=torch.ones(1, U),
    )
    return data, truth


# --------------------------------------------------------------------------
# Generative model
# --------------------------------------------------------------------------
def model(D, predict=False):
    M, F, H, U, T, K, N = (D[k] for k in "M F H U T K N".split())
    C = D["change_week"].shape[0]
    obs = lambda key: None if predict else D[key]

    # --- Model ability: model -> family hierarchy, one vector per model ------
    with pyro.plate("outcome", O, dim=-1):
        alpha = pyro.sample("alpha", dist.Normal(0.0, 2.0))
        sig_fam = pyro.sample("sig_fam", dist.HalfNormal(0.5))
        sig_mod = pyro.sample("sig_mod", dist.HalfNormal(0.3))
        beta_d = pyro.sample("beta_d", dist.Normal(0.0, 1.0))  # difficulty loading
        with pyro.plate("family", F, dim=-2):
            mu_fam = pyro.sample("mu_fam", dist.Normal(0.0, sig_fam))
        with pyro.plate("model", M, dim=-2):
            ability = pyro.sample("ability", dist.Normal(mu_fam[D["family"]], sig_mod))
        with pyro.plate("harness", H, dim=-2):
            gamma = pyro.sample("gamma", dist.Normal(0.0, 0.5))
    # Guides may return plate-padded shapes; normalise before indexing.
    alpha, beta_d = alpha.reshape(O), beta_d.reshape(O)
    ability, gamma = ability.reshape(M, O), gamma.reshape(H, O)

    # --- Developer capacity: random walk over weeks --------------------------
    sig_rw = pyro.sample("sig_rw", dist.HalfNormal(0.1)).reshape(())
    w_acc = pyro.sample("w_acc", dist.Normal(0.0, 1.0)).reshape(())
    with pyro.plate("dev", U, dim=-2):
        z0 = pyro.sample("z0", dist.Normal(0.0, 0.5))
        with pyro.plate("week", T - 1, dim=-1):
            steps = pyro.sample("z_step", dist.Normal(0.0, sig_rw))
    z0, steps = z0.reshape(U, 1), steps.reshape(U, T - 1)
    z = torch.cat([z0, z0 + torch.cumsum(steps, dim=-1)], dim=-1)  # (U, T)

    # --- Process / tooling changes with a ramp-in (MMM adstock analogue) ---
    with pyro.plate("change", C):
        tau = pyro.sample("tau", dist.Normal(0.0, 0.5))
        ramp = pyro.sample("ramp", dist.LogNormal(math.log(3.0), 0.5))
    tau, ramp = tau.reshape(C), ramp.reshape(C)
    weeks = torch.arange(T).float()
    since = (weeks[None, :] - D["change_week"][:, None]).clamp(min=0)  # (C, T)
    on = (weeks[None, :] >= D["change_week"][:, None]).float()
    curve = on * (1 - torch.exp(-since / ramp[:, None]))  # (C, T)
    shift = torch.einsum("c,cu,ct->ut", tau, D["exposed"], curve)  # (U, T)

    # --- Tasks: latent difficulty, measured by noisy indicators ---------------
    lam = pyro.sample("lam", dist.HalfNormal(1.0).expand([2]).to_event(1)).reshape(2)
    ind_sd = pyro.sample("ind_sd", dist.HalfNormal(1.0).expand([2]).to_event(1)).reshape(2)
    with pyro.plate("task", K):
        d = pyro.sample("d", dist.Normal(0.0, 1.0)).reshape(K)
        pyro.sample("words", dist.Normal(lam[0] * d, ind_sd[0]), obs=D["words"])
        pyro.sample("files", dist.Normal(lam[1] * d, ind_sd[1]), obs=D["files"])

    # --- Sessions: assignment mechanism, then outcomes ------------------------
    pi = pyro.sample("pi", dist.Normal(0.0, 1.0).expand([M]).to_event(1)).reshape(M)
    kappa = pyro.sample("kappa", dist.Normal(0.0, 1.0).expand([M]).to_event(1)).reshape(M)
    sd_cost = pyro.sample("sd_cost", dist.HalfNormal(1.0)).reshape(())
    conc = pyro.sample("churn_conc", dist.LogNormal(math.log(20.0), 1.0)).reshape(())
    k_i = D["sess_task"]
    u_i, t_i = D["task_dev"][k_i], D["task_week"][k_i]
    m, h, dk = D["m"], D["h"], d[k_i]
    a = ability[m]  # (N, O)
    with pyro.plate("session", N):
        # Who picks which model. Switchback sessions follow a known random schedule.
        logits = pi + kappa * dk[:, None]
        logits = torch.where(D["switchback"][:, None], torch.zeros_like(logits), logits)
        pyro.sample("m", dist.Categorical(logits=logits), obs=m)

        def lin(o):
            return alpha[o] + a[:, o] + gamma[h, o] + beta_d[o] * dk

        pyro.sample("acc", dist.Bernoulli(logits=lin(ACC) + w_acc * z[u_i, t_i]), obs=obs("acc"))
        pyro.sample("log_cost", dist.Normal(lin(COST), sd_cost), obs=obs("log_cost"))
        p = torch.sigmoid(lin(CHURN))
        pyro.sample(
            "churn",
            dist.BetaBinomial(conc * p, conc * (1 - p), total_count=D["lines"]),
            obs=obs("churn"),
        )

    # --- Task cycle time: exposure-weighted model speed, capacity, changes ---
    sd_ct = pyro.sample("sd_ct", dist.HalfNormal(1.0)).reshape(())
    speed_k = torch.zeros(K).index_add(0, k_i, a[:, SPEED]) / D["n_sess"]
    u_k, t_k = D["task_dev"], D["task_week"]
    loc = alpha[SPEED] + beta_d[SPEED] * d - speed_k - z[u_k, t_k] - shift[u_k, t_k]
    with pyro.plate("task_outcome", K):
        if predict:
            pyro.sample("log_ct", dist.Normal(loc, sd_ct))
        else:
            cens = D["censored"]
            pyro.sample("log_ct", dist.Normal(loc, sd_ct).mask(~cens), obs=D["log_ct"])
            surv = 1 - dist.Normal(loc, sd_ct).cdf(D["log_ct"])
            pyro.factor("log_ct_censored", torch.where(cens, surv.clamp(min=1e-6).log(), 0.0))


# --------------------------------------------------------------------------
# Fit, compare, and run a counterfactual
# --------------------------------------------------------------------------
def naive_logit_diff(y, m, a_, b_):
    pa, pb = y[m == a_].mean(), y[m == b_].mean()
    return (torch.logit(pa) - torch.logit(pb)).item()


def main():
    pyro.set_rng_seed(1)
    D, truth = simulate()
    print(f"simulated {D['K']} tasks, {D['N']} sessions, {int(D['censored'].sum())} censored tasks")

    guide = AutoDiagonalNormal(model)  # use NUTS for real fits
    svi = SVI(model, guide, pyro.optim.ClippedAdam({"lr": 0.02}), Trace_ELBO())
    for step in range(4000):
        loss = svi.step(D)
        if step % 1000 == 0:
            print(f"step {step:5d}  elbo loss {loss:10.1f}")

    post = Predictive(model, guide=guide, num_samples=400, return_sites=["ability", "tau", "kappa"])(D)
    ab = post["ability"].squeeze()  # (S, M, O)
    contrast = ab[:, 3, :] - ab[:, 0, :]
    true_c = truth["ability"][3] - truth["ability"][0]
    naive_acc = naive_logit_diff(D["acc"], D["m"], 3, 0)
    print("\nmodel 3 vs model 0 (true / naive / posterior mean [90% interval])")
    for name, o in [("accepted (logit)", ACC), ("speed", SPEED), ("churn (logit)", CHURN), ("log cost", COST)]:
        q = torch.quantile(contrast[:, o], torch.tensor([0.05, 0.95]))
        naive = f"{naive_acc:+.2f}" if o == ACC else "  n/a"
        print(
            f"  {name:17s} {true_c[o]:+.2f} / {naive} / {contrast[:, o].mean():+.2f} "
            f"[{q[0]:+.2f}, {q[1]:+.2f}]  P(>0)={(contrast[:, o] > 0).float().mean():.2f}"
        )
    tau = post["tau"].squeeze()
    print(f"  process change tau  {truth['tau']:+.2f} / n/a / {tau.mean():+.2f}")
    kappa = post["kappa"].reshape(-1, D["M"]).mean(0)
    print(f"  selection kappa     {[round(x, 2) for x in truth['kappa'].tolist()]} -> {[round(x, 2) for x in kappa.tolist()]}")

    # Counterfactual: do(model := 3) vs do(model := 0) for every session, keeping
    # each task's inferred difficulty (abduction), then predict cycle time.
    pred = Predictive(model, guide=guide, num_samples=200, return_sites=["log_ct", "acc"])
    out = {}
    for mm in (0, 3):
        Dcf = dict(D, m=torch.full_like(D["m"], mm))
        s = pred(Dcf, predict=True)
        out[mm] = (s["log_ct"].exp().median(dim=-1).values, s["acc"].mean(dim=-1))
    ct_ratio = out[3][0] / out[0][0]
    acc_diff = out[3][1] - out[0][1]
    print("\ncounterfactual, all sessions on model 3 vs model 0:")
    print(f"  median cycle time ratio {ct_ratio.mean():.2f} [{torch.quantile(ct_ratio, 0.05):.2f}, {torch.quantile(ct_ratio, 0.95):.2f}]")
    print(f"  accepted-output rate    {acc_diff.mean():+.3f} [{torch.quantile(acc_diff, 0.05):+.3f}, {torch.quantile(acc_diff, 0.95):+.3f}]")


if __name__ == "__main__":
    main()
