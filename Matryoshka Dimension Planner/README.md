# Matryoshka Dimension Planner

Pick how many embedding dimensions to keep and how to store them (float32, int8, binary or binary with rescoring) from measured recall on your own data, not from a blog post. One Mojo file that reads your embeddings, replays exact search against every candidate and prints the cheapest configuration that still clears a recall target with statistical confidence.

**Language:** Mojo | **Lines:** 979 | **Added:** 2026-12-08

## What this solves

Most current embedding models can be shortened. OpenAI text-embedding-3, Nomic Embed, Jina, Snowflake Arctic Embed, mxbai and a long list of open models are trained with Matryoshka Representation Learning, which means the first 256 of 1024 dimensions are supposed to carry most of the meaning. Every vector database also offers int8 scalar quantization and binary quantization. Put those two knobs together and a 1024 dimension float32 index of 50 million vectors can shrink from about 190 GiB to under 2 GiB.

The question nobody answers well is how far you can go on your data before retrieval quality falls apart. The numbers in model cards come from MTEB, which is not your corpus. Teams pick 256 dims and binary because a vendor post said so, ship it and find out a month later that recall on their long tail of near duplicate support tickets dropped by a third.

This planner answers that question directly. You give it a CSV of embeddings from your own corpus (and optionally a CSV of real query embeddings). It computes exact full dimension nearest neighbours as ground truth, then runs exact search again for every combination of prefix length and storage encoding. It reports recall@k, a one sided 95% lower confidence bound on that recall, the 10th percentile of per query recall, top 1 agreement and the RAM cost per vector and for the whole index. It then picks the cheapest configuration that passes both the confidence bound and the tail floor, prints a single `RECOMMEND` line you can grep in CI and exits with a code that tells a pipeline whether a safe configuration exists.

## Why I built it

I kept seeing the same three bugs in Matryoshka rollouts, including in my own code.

The first is truncating without renormalizing. If you slice the first 256 values of a unit vector and keep using cosine similarity through a dot product, every row now has a different norm and the ranking gets a per row bias. The planner always renormalizes each prefix in `prefix_normalized`, so the numbers it reports are the numbers you will get when you do it right.

The second is measuring recall with plain id overlap. Real corpora are full of exact or near exact duplicates: boilerplate footers, repeated headers, the same FAQ chunk copied into three products. If the full dimension search returns copy 17 and the truncated search returns copy 18, an id overlap metric calls that a miss. That fake loss pushes people toward larger, more expensive configs for no reason. The planner counts a returned item as a hit when its true full dimension score is at least the true k-th score, which is what you actually care about.

The third is trusting a mean on a small sample. A recall of 0.96 on 80 queries could easily be 0.91 on the next 80. The planner reports a lower confidence bound and refuses to call a config a pass on the mean alone. It also checks the 10th percentile, because an index that is perfect for most queries and useless for one in ten is a support incident, not a 0.95 recall system.

I also wanted the tool to tell me when truncation is a bad idea in the first place. Not every model is Matryoshka trained. Some providers expose a `dimensions` parameter on models where the head of the vector is no more informative than the tail. The prefix energy check catches that before you run a migration.

## When to use it

Use it before you choose an index configuration for a new embedding model, before you migrate an existing index to shorter vectors or to int8 or binary storage. It also works as a CI gate when you change embedding models or fine tune one. It is also useful when finance asks why the vector database bill is that large and you need a defensible number for how much you can cut.

It is an offline planner, not a search engine. It runs brute force search on purpose so that the only source of error it measures is the truncation and the encoding, not an ANN index's own recall loss. Feed it a representative sample: a few thousand to a few tens of thousands of corpus rows and a few hundred queries is enough to make a decision. Measure your ANN index recall separately once you have picked the storage format.

Do not use it with embeddings whose dimensions were shuffled or reduced by PCA after export. The whole point of a Matryoshka prefix is that the order of dimensions is the order the model produced.

## How it works

Everything lives in `MatryoshkaDimensionPlanner.mojo`.

**Input.** `load_csv` reads one embedding per line, comma separated. Blank lines and lines starting with `#` are skipped. Rows with the wrong number of columns, cells that are not numbers and NaN or infinite values are rejected with the file name, line number and column, so a broken export fails loudly instead of skewing the result. Queries come either from `--queries` or from `holdout_queries`, which takes a deterministic stride sample of the corpus and records each query's own row id so that search never returns the query itself.

**Ground truth.** `plan` normalizes the full vectors once and computes exact top k for every query using `exact_dot_rows`, which accumulates in Float64 so the reference ranking is not itself a float32 rounding artefact. It stores the true k-th score and the true top 1 score per query. Queries with zero norm are skipped and counted. Corpus rows with zero norm are kept but reported, since they can only ever score zero.

**Candidate dimensions.** By default `default_dims` tries powers of two from 32 up to the full size. `--dims` overrides that and `clean_dims` sorts, deduplicates, clips and always adds the full dimension as a baseline row.

**Matryoshka check.** `prefix_energy` measures the average share of squared norm held by the first d dimensions. A Matryoshka trained model concentrates energy at the front, so the share at d=64 of 1024 is far above the uniform 0.0625. If the smallest candidate's share is below `NOT_MRL_RATIO` (1.15) times the uniform share, the report prints a warning that the model does not look Matryoshka trained.

**Encodings.** For each dimension the planner builds four indexes:

- `ENC_F32` keeps float32 prefixes and scores with `dot_rows`.
- `ENC_I8` uses `quantize_i8`, one symmetric scale per vector, codes clamped to [-127, 127]. It scores with integer accumulation in `dot_i8`.
- `ENC_BIN` keeps one sign bit per dimension via `pack_signs` and ranks by Hamming distance computed with `hamming` and a portable `popcount64`.
- `ENC_BIN_RESCORE` takes the `k * oversample` best binary candidates and rescores them with full dimension float32. This is the pattern most vector databases now recommend for binary quantization. Only the bit codes are counted as hot memory. The full vectors are assumed to live on a cold tier and the report says how many of them each query reads.

`hot_bytes_per_vector` gives the RAM cost of each encoding: 4d for float32, d + 4 for int8 (the scale is a float32) and 8 bytes per 64 bit word for binary.

**Ranking.** `TopK` is a bounded sorted buffer with a total order: higher score first, lower id on ties. Without a deterministic tie break, two runs of the same config can disagree and that noise shows up as recall loss that is not real.

**Scoring.** For each query and config the true full dimension score of every returned id is looked up and `tie_aware_hits` counts how many reach the true k-th score within `TIE_EPS`. Per query recall is hits divided by k. Across queries the planner computes the mean, the sample standard error and a one sided lower bound using `Z_ONE_SIDED_95`. `shell_sort` orders the per query recalls to read off the 10th percentile. Top 1 agreement is reported as an extra column because it matters for single answer RAG.

**Decision.** A config passes when its lower bound is at least `--target` and its 10th percentile is at least `--floor`. Among passing configs the one with the fewest hot bytes per vector wins, with ties broken by fewer dimensions. If nothing passes, the best lower bound is reported as `NO_CONFIG_MEETS_TARGET` and the process exits with `EXIT_NO_CONFIG` (2). Input errors exit with `EXIT_INPUT_ERROR` (1).

There is a useful guarantee built into the binary rows: because `TopK` ordering is deterministic, the binary top k is always a prefix of the binary top `k * oversample`, so rescoring can never lower recall. The self test asserts this for every dimension.

## Usage

Run the built in checks and a synthetic demo (a 3000 by 384 Matryoshka shaped corpus):

```bash
mojo run MatryoshkaDimensionPlanner.mojo --self-test
```

Plan from your own corpus, using 256 holdout rows as queries:

```bash
mojo run MatryoshkaDimensionPlanner.mojo --corpus corpus.csv
```

Plan with real query embeddings, k of 20, a stricter target and a specific set of prefixes:

```bash
mojo run MatryoshkaDimensionPlanner.mojo \
  --corpus corpus.csv \
  --queries queries.csv \
  --k 20 --target 0.97 --floor 0.85 \
  --dims 128,256,512 --oversample 8
```

All options:

| Option | Default | Meaning |
|---|---|---|
| `--corpus PATH` | none | CSV, one embedding per line, dimensions in model order |
| `--queries PATH` | holdout | CSV of query embeddings with the same dimension |
| `--holdout N` | 256 | holdout query count when `--queries` is absent |
| `--k N` | 10 | neighbours per query |
| `--target X` | 0.95 | required lower confidence bound on recall@k |
| `--floor X` | 0.80 | required 10th percentile of per query recall |
| `--dims a,b,c` | powers of two from 32 | candidate prefix sizes, full size always added |
| `--oversample N` | 4 | binary candidates per wanted result before rescoring |
| `--self-test` | off | run checks and the synthetic demo |

The output is a prefix energy table, then one row per config with dims, encoding, bytes per vector, total index size, mean recall, lower bound, p10, top 1 agreement and a verdict column (`PICK`, `pass` or `-`). The last line is machine readable:

```
RECOMMEND dim=256 encoding=int8 bytes_per_vector=260 recall=0.9812 lcb=0.9764 p10=0.90 saving=0.937
```

In CI, run the planner on a fixed sample after any embedding model change and fail the job on exit code 2. Exporting a sample to CSV from Python takes one line with `numpy.savetxt(path, vectors, delimiter=",")`.

## Notes

The search is brute force and single threaded, with cost of roughly queries times corpus rows times dimensions for each of the four encodings at each candidate size. A 20000 row sample with 256 queries at 1024 dimensions finishes in a reasonable time. For a much larger corpus, sample it. Sampling the corpus makes the task slightly easier than production, since fewer distractors exist, so keep some margin on the target.

The confidence bound is a normal approximation on per query recall. It is honest for a few hundred queries and the report warns when fewer than `MIN_CONFIDENT_QUERIES` (200) are evaluated. When every query scores 1.0 the standard error is zero and the bound equals the mean, which is correct for the sample but says nothing about queries you did not test.

Holdout queries are corpus documents, not user questions. Asymmetric models (separate query and document prompts) behave differently on real queries, so pass `--queries` with embeddings produced by the query prompt whenever you can.

int8 here uses a per vector scale. Some databases use a per dimension scale fitted on the corpus, which is usually slightly better at very low dimensions. Treat the int8 row as a conservative estimate for those engines.

Binary quantization on fewer than about 512 dimensions is usually poor without rescoring. The planner will show you exactly how poor on your data rather than leave you to guess.
