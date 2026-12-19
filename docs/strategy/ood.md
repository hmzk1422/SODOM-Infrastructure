# Autoencoded Regime Routing: Unsupervised State Detection and Out-of-Distribution Caching in Algorithmic Execution using Mixture of Experts
> ### Research Hypotheses
>
> **H1 — Market Recurrence**  
> Previously observed latent market states recur over time with sufficiently high similarity to remain relevant. States that become stale, rarely recur, or consistently exhibit low similarity should lose relevance and eventually be removed from the active regime cache.
>
> **H2 — Latent Regime Persistence**  
> Once a latent market state is identified, it persists for a sufficient duration to provide a meaningful execution horizon. This can be evaluated through regime autocorrelation, state-transition probabilities, and episode duration.
>
> **H3 — Predictable Expert Specialization**  
> Conditional on a sufficiently similar latent state, the historically associated expert retains predictable out-of-sample performance. Similarity to a latent state should therefore provide information about which specialized expert is likely to perform well.

Explanatory Data Analysis (EDA): -  
Historical Walkforward with Purged Chronological Walkforwards and Monte Carlo: -  


## 1. System Architecture
The proposed system addresses the fundamental challenge of financial market non-stationarity - when data distribution shifts degrade static model performance - by decoupling regime recognition and trade execution. The framework consists of two-layer hierarchical architecture.
### 1.1 Layer 1: Latent Regime Detection & Memory Caching 
An unsupervised representation learner (e.g. autoencoder, Hidden Semi-Markov Model, VQ-VAE, etc) compresses high dimensional market features $x_t \in \mathbb{R}^d$ into a lower dimensional latent embedding $z_t \in \mathcal{Z}$. The system maintains a dynamic cache $C_t$ of verified latent state centroids $\{\bar{z}_1, \bar{z}_2, \dots, \bar{z}_k\}$.
### 1.2 Layer 2: Expectancy-weighted Mixture of Experts (MoE)
A set of specialized execution models $\{M_1, M_2, \dots, M_K\}$ mapped to cached latent states. Model routing is governed by an Expectancy Function $E[RR \mid S]$, which estimates the risk-reward ratio and win rate as a function of the similarity score $S(z_t, \bar{z}_k)$ between the current state $z_t$ and the historical cluster $\bar{z}_k$.
### Latent Null / Abstention Mechanism
To prevent novel market states from being forcibly assigned to an existing regime, the system maintains a **Latent Null** state for observations with insufficient similarity to any verified regime.

Define:

$$
S_t^* = \max_{k \in C_t} S(z_t, \bar{z}_k)
$$

If

$$
S_t^* < \tau
$$

the observation is classified as **Latent Null** and routed to a separate cache rather than a live expert.

Novel observations are accumulated until sufficient evidence exists to determine whether they form a recurring and profitable regime. A candidate state may be promoted to the verified regime cache when it satisfies predefined requirements such as minimum sample size and positive lower-confidence-bound expectancy.

$$
\text{Novel State}
\rightarrow
\text{Latent Null}
\rightarrow
\text{Evidence Accumulation}
\rightarrow
\text{Validation}
\rightarrow
\text{Verified Regime}
$$

Until validation, associated trades remain paper trades. This allows the system to discover new regimes without immediately exposing live capital to unvalidated states.


```mermaid
flowchart TD
    X["Market State x_t"]
    ENC["Autoencoder / Encoder"]
    Z["Latent State z_t"]
    SIM["Similarity Metric S(.)"]

    X --> ENC
    ENC --> Z
    Z --> SIM

    SIM --> DEC{Similarity Threshold τ}

    DEC -->|"Max S(z_t, z_k) ≥ τ"| MATCH["Regime Match"]
    DEC -->|"Max S(z_t, z_k) < τ"| NULL["Latent Null"]

    MATCH --> EXP["Evaluate Expectancy<br/>E[RR | S]"]
    NULL --> CACHE["Route to Paper<br/>Trading Cache"]

    EXP --> RR{Expectancy}
    RR -->|"E[RR] > 0"| LIVE["Live Execution"]
    RR -->|"E[RR] ≤ 0"| PAPER["Paper Execution"]
```

## 2. Methodology & Mathematical Formulation
### 2.1 Latent Space Encoding & Similarity Score
*Take current market condition, compress them into smaller numerical representations, compare the representation to previously seen latents*  

Let $x_t \in \mathbb{R}^d$ represent the market feature vector at time step $t$ (e.g., microstructural volatility, order book imbalance, normalized volume). An encoder $f_\theta: \mathbb{R}^d \to \mathcal{Z}$ maps $x_t$ to a continuous latent representation $z_t = f_\theta(x_t)$.  
The similarity score $S(z_t, \bar{z}_k) \in [0, 1]$ between $z_t$ and a cached regime centroid $\bar{z}_k$ is computed via cosine similarity:$$S(z_t, \bar{z}_k) = \frac{z_t \cdot \bar{z}_k}{\Vert{}z_t\Vert{}_2 \Vert{}\bar{z}_k\Vert{}_2}$$

### 2.2 Expectancy-Weighted Gating (Layer 2)
*Among the models whose historical market conditions look similar to the current market, choose the one whose historical performance is strongest after penalizing unreliable estimates.*

Let $RR$ denote the trade risk-reward outcome. For each expert $M_k$, historical trades are binned by similarity thresholds $\mathcal{B} = \{[0.5, 0.6), [0.6, 0.7), \dots, [0.9, 1.0]\}$.The empirical expected return $\hat{\mu}_k(S)$ for expert $M_k$ given similarity $S$ is computed using the Lower Confidence Bound (LCB) to account for sample size variance:$$\hat{\mu}_k(S) = \bar{RR}_k(S) - c \cdot \frac{\sigma_k(S)}{\sqrt{n_k(S)}}$$

Where:
- $\bar{RR}_k(S)$ is the mean risk-reward ratio in similarity bin $S$.
- $\sigma_k(S)$ is the sample standard deviation.
- $n_k(S)$ is the number of historical trades executed in that similarity bin.
- $c$ is a hyperparameter tuning the statistical significance bound (e.g., $c = 1.96$ for a $95\%$ confidence level).

The active expert $M^*$ is selected via:$$M^* = \arg\max_{k \in \{1, \dots, \vert{}C_t\vert{}\}} \hat{\mu}_k(S(z_t, \bar{z}_k))$$


## 3. Findings & Discovery
There was no conclusive evidence that the regime specialists outperform a
single global ridge model. In
[regime_report.txt](../../uets_cold/eda/ood_2/regime_report.txt), specialist
models improved only 41.9% of 8,240 regime/horizon observations versus the
global MAE baseline. The sample-weighted average specialist skill was
`-0.0019`, meaning the specialists were about 0.19% worse than the global
model overall. By horizon, the weighted result remained slightly negative:
approximately `-0.31%` at 1 step and `-0.12%` at 5 steps.

The differences were concentrated and unstable. K-means routing was closer to
the global baseline (`ts2vec` 42.2%, `tcn` 46.5%, `vq-vae` 44.3% positive
cases), while HDBSCAN routing performed worse (`ts2vec` 32.3%, `tcn` 41.6%,
`vq-vae` 26.0%). The HDBSCAN result also contains very large negative skill
values in sparse regimes, so the test is sensitive to regime sample count and
routing quality rather than showing a stable specialist advantage.

These are MAE results for next-step cumulative log-return forecasts, not
execution PnL. A lower forecast error does not prove that an expert produces
better entries, exits, sizing or risk-adjusted returns. For live trading, the
negative but small aggregate specialist gap is not strong enough to justify
routing solely for forecast accuracy; experts would need to be tested in the
real UETS execution loop against fills, slippage, costs, barriers, position
limits and out-of-sample regime abstention. The present result supports keeping
the global model as the control and treating specialist routing as experimental.
