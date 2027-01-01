# LLM Judge Debiaser

Your LLM judge says the new model is better by 6 points and your human reviewers say it is worse by 10. This R script takes thousands of cheap judge scores and a few hundred human labels, corrects the judge and gives you a confidence interval for the real difference between two systems.

**Language:** R | **Lines:** 1151 | **Added:** 2026-12-31

## What this solves

Most teams now grade LLM output with another LLM. It is cheap, it scales and it produces a number for every row. The trouble is that the number is an opinion and it leans one way.

If the judge were wrong by the same amount on every system it would not matter much, because the error would cancel when you subtract one system from another. It does not cancel. Judges are known to prefer longer answers, confident answers and answers from their own model family. When the candidate writes longer answers than production, the judge gives it credit that a human would not. So the quantity you need to worry about is the difference in judge bias between the two systems.

More judge calls do not help. They make the interval narrower around the wrong number. Here is the real output of this script on its own demo data, where the candidate is genuinely worse:

```
canary vs prod: WORSE
  debiased    -0.1044  [-0.1546, -0.0542]
  human only  -0.0825  [-0.1382, -0.0268]
  judge only  +0.0630  [+0.0415, +0.0845]  would say: better
  judge tilt  +0.1725  [+0.1157, +0.2293]  the judge treats the two systems differently
  the judge alone would have led to a different decision
```

The judge only interval excludes zero on the wrong side. Anybody reading that dashboard ships the regression.

The opposite approach is to ignore the judge and use human labels only. That is honest but expensive. This script uses both: the human labels remove the bias and the judge scores remove noise, so you get a valid answer with fewer labels.

## Why I built it

The statistics for this exist. Prediction powered inference, the PPI++ tuning that followed it, cross prediction and active statistical inference are all published. The short version you find in notebooks is about five lines long: take the judge mean, add the average human minus judge gap, done.

Those five lines break in real eval data. They assume the human labels are a random sample, while in practice people label the rows the judge failed. They treat two systems scored on the same prompts as independent. They treat ten turns of one conversation as ten independent facts. They drop rows where the judge refused or timed out. And when 40 human labels all agree with the judge they report an interval of zero width.

I wanted the version that handles all of that, refuses to answer when it should and runs in CI with base R and no packages to install.

## When to use it

- You compare prompts, models, RAG pipelines or agents with an LLM as a judge and have some human labels.
- You need a pass or fail gate in CI with a tolerated loss, not a chart.
- You want to know how many human labels to buy before you buy them.
- You have budget for 200 more labels and want to spend them on the rows where the judge is least reliable.
- You want to check whether your judge favours one system over another.

It is not for choosing between two judges and it does not call any model. It reads scores you already have.

## How it works

**Loading.** `load_scores` reads one row per item and system. It accepts numbers, true and false, or pass and fail. A duplicate item and system pair is an error because it would be counted twice. If the judge scores 1 to 10 while humans say 0 or 1, the script stops and asks for `--judge-range` instead of guessing.

**How the labels were chosen.** `assign_inclusion` gives every labelled row a probability of having been chosen. There are three designs:

| `--labelling` | Meaning |
|---|---|
| `random` | Labels are a random sample of items |
| `judge` | The chance of review depended only on the judge score, for example more failures than passes |
| `prob` | The file carries the exact probability in `label_prob` |

The default is `auto`: it uses `label_prob` if the column exists and `random` if not. `selection_check` then tests whether the labelled rows look like the pool, both in judge score and in missing judge scores. If the p value falls under `SELECTION_P_THRESHOLD` the comparison is blocked. For the `judge` design every score level needs at least `MIN_LABELS_PER_JUDGE_BIN` labels. If humans only ever looked at failures, nothing in the data can tell you how often the judge wrongly passes something, so the script says so and stops.

**Calibration.** `cross_fit` learns a mapping from judge score to human label, separately for each system. Each row is predicted by a model that never saw a label from its own cluster, so the calibration cannot flatter itself. `fit_calibrator` supports `linear`, `isotonic`, `identity` and `off`. Linear is the default, because its slope goes to zero when the judge is useless, which leaves you close to the human only answer. Isotonic suits a 1 to 10 judge that bunches up at 8 and 9. Rows with no judge score are kept and get their own average.

**Estimate.** `estimate_mean` computes the mean prediction over every row plus the weighted mean of human minus prediction over the labelled rows. The second part is what removes the bias. The result stays valid if the calibration is poor. A poor calibration only makes the interval wider.

**Variance.** `contrast` adds up each row's contribution inside its cluster before squaring. That one step gives credit for pairing when both systems answered the same prompt, copes with systems that only partly overlap and charges you for correlated turns when you pass `--cluster`. It also adds `PSEUDO_DISAGREEMENTS`, which acts as if two more judge mistakes had been seen. With hundreds of labels you barely notice it. With 40 perfect labels it prevents a false claim of certainty.

**Decision.** `verdict_for` returns `better`, `non_inferior`, `worse` or `unresolved`. With `--segment` the same test runs inside each segment with the alpha shared between them, and a proven loss in one segment changes the result to `segment_worse` even when the overall number looks fine. Several candidates against one baseline also share the alpha.

**Peeking.** If you look after every batch of labels and stop when it passes, a normal 95% interval is no longer 95%. `--anytime N` makes `critical_value` switch to an asymptotic confidence sequence that stays valid at every look and is tightest near N labels. It is wider, and that is the honest price of peeking.

**Planning.** `plan_labels` splits the variance into the part that human labels shrink and the part that judged items shrink. It prints the labels needed with your current pool, the cheapest mix for your `--human-cost` and `--judge-cost` and the cost of using humans only. If the judge is not worth its price it tells you that too.

**Choosing what to label.** `draw_label_sample` gives a higher chance to items where the judge has been wrong before. Part of the budget, set by `--mix`, is spread evenly so no item is ever impossible to draw. The probability is written to `label_prob` and combined with earlier rounds, so the next estimate can undo the uneven sampling.

### Measured coverage

I simulated each design and counted how often the 95% interval held the true difference. These are 700 to 1500 simulated experiments per row:

| Scenario | Coverage | Width | Human only width |
|---|---:|---:|---:|
| Random labels, 200 of 2000 items | 94.9% | 0.139 | 0.171 |
| Random labels, 40 of 2000 items | 97.8% | 0.346 | 0.413 |
| 1 to 10 judge with isotonic, 200 labels | 94.9% | 0.104 | 0.171 |
| Conversations of 5 turns, 300 labels | 96.2% | 0.125 | 0.140 |
| Judge wrong on 2% of rows, 100 labels | 96.9% | 0.094 | 0.120 |
| Two rounds through `sample` | 96.1% | 0.125 | 0.152 |

The judge only interval covered the truth 0% of the time in every row except the fifth, where I gave the judge no tilt. Width shrinks with the square root of labels, so 0.104 against 0.171 is worth about 2.7 times the labels.

## Usage

Try it with no data of your own:

```bash
Rscript LlmJudgeDebiaser.R demo --items 3000 --labels 400 --out demo.csv
Rscript LlmJudgeDebiaser.R estimate --input demo.csv --baseline prod --margin 0.05 --segment task
```

Your file needs these columns. Leave `human` blank where nobody reviewed the row:

```csv
item,system,judge,human
q1,prod,1,1
q1,canary,1,0
q2,prod,0,
q2,canary,1,
```

A CI gate with a 1 to 10 judge, multi turn conversations and JSON output:

```bash
Rscript LlmJudgeDebiaser.R estimate --input scores.csv \
  --baseline prod --candidate canary \
  --judge-range 1,10 --calibration isotonic \
  --cluster conversation_id --margin 0.02 \
  --json --out report.json
```

Ask for the next 200 items to label, fill in `human` where `label_request` is 1, then estimate again on the same file:

```bash
Rscript LlmJudgeDebiaser.R sample --input scores.csv --labels 200 --out to_label.csv
Rscript LlmJudgeDebiaser.R estimate --input to_label.csv --baseline prod --margin 0.02
```

Exit codes:

| Code | Meaning |
|---:|---|
| 0 | Every comparison is better or non inferior |
| 1 | Bad input or options |
| 2 | At least one candidate is worse, overall or in a segment |
| 3 | Unresolved, or blocked because the labels cannot support an answer |

Run the tests from this folder. The optional number is how many simulated experiments to run per coverage scenario:

```bash
Rscript LlmJudgeDebiaserTest.R 200
```

You can also `source("LlmJudgeDebiaser.R")` from your own R code. The command line part only runs when the file is executed directly.

## Notes

- Base R only. I tested it on R 4.3.3. A file of 400,000 rows takes about 2 seconds.
- In the system table, `bias` is the judge minus the human on labelled rows and `worth` is how many plain human labels would give the same precision. In the demo 400 labels on `prod` were worth 841.
- If a file from `sample` still has blank requests, the script warns you. Raters who skip hard rows bring the bias back and no formula can see that from the outside.
- With `--labelling judge` you are promising that reviewers picked rows by judge score alone. If they also picked by topic or by customer, use `label_prob`.
- `label_prob` must be right relative to the other rows. The selection check catches large mistakes, not small ones.
- Human labels are treated as the truth. If two raters disagree often, average them into one score first and pass `--score-range`.
- Keep raters blind to the judge score. If every label matches the judge the script raises a warning.
- Use the same judge prompt and judge model for all rows of a system. Two systems may use different judges, since each one gets its own calibration.
- Comparisons need at least 30 labelled clusters per system by default. You can lower `--min-labels`, but not under 10.
- The plan is itself an estimate from your current labels. Treat it as a good budget figure, not a guarantee.
- The anytime interval covers repeated looks at a growing set of random labels on a fixed pool. It is a large sample result, so start looking after the first 30 or so labels.
- Same file and same `--seed` give the same answer, whatever the row order.
