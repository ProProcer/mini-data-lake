"""Causal inference module: Naive vs Difference-in-Differences (DiD) & DoWhy Propensity Score Matching."""

from __future__ import annotations

import json
import warnings
from pathlib import Path
from typing import Any

import matplotlib.pyplot as plt
import pandas as pd
import statsmodels.formula.api as smf
from dowhy import CausalModel
from sklearn.linear_model import LogisticRegression
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler

from analytics.common import query_trino_df

warnings.filterwarnings("ignore", category=FutureWarning)


def compute_did_and_naive(panel: pd.DataFrame) -> dict[str, Any]:
    pre = panel[panel["is_post"] == 0]
    post = panel[panel["is_post"] == 1]

    naive_spend = float(
        post.loc[post["treated"] == 1, "fintech_spend_usd"].mean()
        - post.loc[post["treated"] == 0, "fintech_spend_usd"].mean()
    )
    naive_ret = float(
        post.loc[post["treated"] == 1, "fintech_retained"].mean()
        - post.loc[post["treated"] == 0, "fintech_retained"].mean()
    )

    t_post = post[post["treated"] == 1]
    t_pre = pre[pre["treated"] == 1]
    c_post = post[post["treated"] == 0]
    c_pre = pre[pre["treated"] == 0]

    did_spend_2x2 = float(
        (t_post["fintech_spend_usd"].mean() - t_pre["fintech_spend_usd"].mean())
        - (c_post["fintech_spend_usd"].mean() - c_pre["fintech_spend_usd"].mean())
    )
    did_ret_2x2 = float(
        (t_post["fintech_retained"].mean() - t_pre["fintech_retained"].mean())
        - (c_post["fintech_retained"].mean() - c_pre["fintech_retained"].mean())
    )

    # Regression DiD with robust HC3 standard errors and baseline controls
    did_ols = smf.ols(
        "fintech_spend_usd ~ treated + is_post + treated:is_post "
        "+ baseline_orders + baseline_clicks + prior_fintech_active",
        data=panel,
    ).fit(cov_type="HC3")
    did_est = float(did_ols.params["treated:is_post"])
    did_se = float(did_ols.bse["treated:is_post"])
    did_pval = float(did_ols.pvalues["treated:is_post"])
    ci_low, ci_high = [float(x) for x in did_ols.conf_int().loc["treated:is_post"]]

    did_ret_ols = smf.ols(
        "fintech_retained ~ treated + is_post + treated:is_post "
        "+ baseline_orders + baseline_clicks + prior_fintech_active",
        data=panel,
    ).fit(cov_type="HC3")

    return {
        "n_users": int(panel["ecosystem_user_id"].nunique()),
        "treated_users": int(post[post["treated"] == 1]["ecosystem_user_id"].nunique()),
        "control_users": int(post[post["treated"] == 0]["ecosystem_user_id"].nunique()),
        "naive_spend_diff_usd": round(naive_spend, 4),
        "naive_retention_diff": round(naive_ret, 4),
        "did_spend_2x2_usd": round(did_spend_2x2, 4),
        "did_spend_ols_usd": round(did_est, 4),
        "did_spend_se": round(did_se, 4),
        "did_spend_ci_95": [round(ci_low, 4), round(ci_high, 4)],
        "did_spend_pvalue": round(did_pval, 8),
        "did_retention_2x2": round(did_ret_2x2, 4),
        "did_retention_ols": round(float(did_ret_ols.params["treated:is_post"]), 4),
        "did_retention_pvalue": round(float(did_ret_ols.pvalues["treated:is_post"]), 8),
        "cohort_means": {
            "treated_pre_spend": round(float(t_pre["fintech_spend_usd"].mean()), 2),
            "treated_post_spend": round(float(t_post["fintech_spend_usd"].mean()), 2),
            "control_pre_spend": round(float(c_pre["fintech_spend_usd"].mean()), 2),
            "control_post_spend": round(float(c_post["fintech_spend_usd"].mean()), 2),
        },
    }


def test_parallel_trends(weekly: pd.DataFrame) -> dict[str, Any]:
    pre_weekly = weekly[weekly["is_post"] == 0].copy()
    model = smf.ols("avg_fintech_spend_usd ~ treated + week_idx + treated:week_idx", data=pre_weekly).fit()
    return {
        "pre_interaction_coef": round(float(model.params["treated:week_idx"]), 4),
        "pre_interaction_pvalue": round(float(model.pvalues["treated:week_idx"]), 4),
        "parallel_trends_supported": bool(model.pvalues["treated:week_idx"] >= 0.05),
    }


def run_dowhy_psm(panel: pd.DataFrame) -> dict[str, Any]:
    post = panel[panel["is_post"] == 1].copy()
    common_causes = [
        "baseline_orders",
        "baseline_ecommerce_spend",
        "baseline_clicks",
        "baseline_fintech_spend",
        "prior_fintech_active",
    ]
    model = CausalModel(
        data=post,
        treatment="treated",
        outcome="fintech_spend_usd",
        common_causes=common_causes,
    )
    identified = model.identify_effect(proceed_when_unidentifiable=True)

    psm_est = model.estimate_effect(
        identified,
        method_name="backdoor.propensity_score_matching",
        target_units="att",
        method_params={
            "propensity_score_model": make_pipeline(
                StandardScaler(), LogisticRegression(max_iter=1000)
            )
        },
    )
    lr_est = model.estimate_effect(
        identified,
        method_name="backdoor.linear_regression",
    )

    refute_random = model.refute_estimate(
        identified, lr_est, method_name="random_common_cause"
    )
    refute_placebo = model.refute_estimate(
        identified,
        lr_est,
        method_name="placebo_treatment_refuter",
        placebo_type="permute",
        num_simulations=20,
    )
    refute_subset = model.refute_estimate(
        identified,
        lr_est,
        method_name="data_subset_refuter",
        subset_fraction=0.8,
        num_simulations=20,
    )

    return {
        "dowhy_psm_att_usd": round(float(psm_est.value), 4),
        "dowhy_linear_ate_usd": round(float(lr_est.value), 4),
        "refutations": {
            "random_common_cause_new_effect": round(float(refute_random.new_effect), 4),
            "placebo_treatment_new_effect": round(float(refute_placebo.new_effect), 4),
            "placebo_pvalue": round(float(refute_placebo.refutation_result["p_value"]), 4)
            if isinstance(refute_placebo.refutation_result, dict)
            and "p_value" in refute_placebo.refutation_result
            else None,
            "data_subset_new_effect": round(float(refute_subset.new_effect), 4),
        },
    }


def plot_results(weekly: pd.DataFrame, summary: dict[str, Any], assets_dir: Path) -> None:
    assets_dir.mkdir(parents=True, exist_ok=True)
    plt.style.use("seaborn-v0_8-whitegrid")

    # 1. Parallel trends plot
    fig, ax = plt.subplots(figsize=(9, 4.8), dpi=150)
    for grp, label, color in [(1, "Treated (2x Loyalty Promo)", "#d62728"), (0, "Control Cohort", "#1f77b4")]:
        sub = weekly[weekly["treated"] == grp].sort_values("week_idx")
        ax.plot(sub["week_idx"], sub["avg_fintech_spend_usd"], marker="o", linewidth=2.2, label=label, color=color)
    ax.axvline(5.5, color="#333333", linestyle="--", linewidth=1.4, label="Promo Launch (2026-09-15)")
    ax.set_title("Weekly FinTech Spend: Pre-Period Parallel Trends & Post-Promo Lift", fontsize=12, fontweight="bold")
    ax.set_xlabel("Week Index (Week 0 = 2026-08-01)")
    ax.set_ylabel("Mean Weekly FinTech Spend (USD)")
    ax.legend(frameon=True)
    fig.tight_layout()
    fig.savefig(assets_dir / "parallel_trends.png")
    plt.close(fig)

    # 2. Naive vs Causal Bar Chart
    labels = [
        "Naive Correlation\n(Biased)",
        "DiD OLS\n(Unbiased)",
        "DoWhy PSM\n(Matched ATT)",
        "True DGP Lift\n(Ground Truth)",
    ]
    vals = [
        summary["did_and_naive"]["naive_spend_diff_usd"],
        summary["did_and_naive"]["did_spend_ols_usd"],
        summary["dowhy"]["dowhy_psm_att_usd"],
        18.0,
    ]
    colors = ["#e67e22", "#2ecc71", "#27ae60", "#34495e"]
    fig, ax = plt.subplots(figsize=(8, 4.6), dpi=150)
    bars = ax.bar(labels, vals, color=colors, width=0.55)
    for bar, val in zip(bars, vals):
        ax.text(bar.get_x() + bar.get_width() / 2, val + 0.8, f"${val:.2f}", ha="center", fontweight="bold")
    ax.set_title("Loyalty Promo Causal Lift vs. Naive Selection Bias (FinTech Spend USD)", fontsize=12, fontweight="bold")
    ax.set_ylabel("Estimated Incremental FinTech Spend (USD)")
    ax.set_ylim(0, max(vals) * 1.18)
    fig.tight_layout()
    fig.savefig(assets_dir / "naive_vs_causal.png")
    plt.close(fig)


def run_causal_analysis(
    output_json: Path = Path("benchmarks/results/causal_results.json"),
    assets_dir: Path = Path("docs/assets"),
) -> dict[str, Any]:
    panel = query_trino_df("SELECT * FROM iceberg.gold.causal_panel_did")
    weekly = query_trino_df("SELECT * FROM iceberg.gold.causal_weekly_trends ORDER BY week_idx, treated")

    did_res = compute_did_and_naive(panel)
    pt_res = test_parallel_trends(weekly)
    dowhy_res = run_dowhy_psm(panel)

    summary = {
        "true_dgp_lift_spend_usd": 18.0,
        "true_dgp_lift_retention": 0.08,
        "did_and_naive": did_res,
        "parallel_trends": pt_res,
        "dowhy": dowhy_res,
        "selection_bias_inflation_usd": round(
            did_res["naive_spend_diff_usd"] - did_res["did_spend_ols_usd"], 4
        ),
    }

    output_json.parent.mkdir(parents=True, exist_ok=True)
    output_json.write_text(json.dumps(summary, indent=2), encoding="utf-8")
    plot_results(weekly, summary, assets_dir)
    print(json.dumps(summary, indent=2))
    return summary


if __name__ == "__main__":
    run_causal_analysis()
