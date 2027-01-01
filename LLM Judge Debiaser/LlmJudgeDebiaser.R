#!/usr/bin/env Rscript
# LlmJudgeDebiaser: valid system comparisons from many LLM judge scores and a few human labels.
# Base R only. See README.md for the method, the file format and the exit codes.

EXIT_PASS <- 0L
EXIT_ERROR <- 1L
EXIT_WORSE <- 2L
EXIT_UNRESOLVED <- 3L

SELECTION_P_THRESHOLD <- 0.001
PSEUDO_DISAGREEMENTS <- 2
MIN_LABELS_PER_JUDGE_BIN <- 5L
MAX_DISCRETE_BINS <- 10L
CONTINUOUS_BINS <- 5L
RESIDUAL_PRIOR_LABELS <- 5

DEFAULTS <- list(
  input = NULL, out = NULL, baseline = NULL, candidate = NULL,
  item = "item", system = "system", judge = "judge", human = "human",
  cluster = NULL, segment = NULL, prob = "label_prob",
  labelling = "auto", calibration = "linear", direction = "higher",
  `score-range` = NULL, `judge-range` = NULL,
  margin = 0, alpha = 0.05, power = 0.8, `assume-gain` = 0,
  `min-labels` = 30, folds = 10, seed = 1, anytime = 0,
  `human-cost` = 1, `judge-cost` = 0.01,
  labels = NULL, mix = 0.5, items = 2000, json = FALSE, help = FALSE
)
NUMERIC_OPTIONS <- c("margin", "alpha", "power", "assume-gain", "min-labels", "folds", "seed",
                     "anytime", "human-cost", "judge-cost", "labels", "mix", "items")
FLAG_OPTIONS <- c("json", "help")
COMMANDS <- c("estimate", "sample", "demo")

USAGE <- "Usage:
  Rscript LlmJudgeDebiaser.R estimate --input scores.csv --baseline A [--candidate B] [options]
  Rscript LlmJudgeDebiaser.R sample   --input scores.csv --labels N --out to_label.csv [options]
  Rscript LlmJudgeDebiaser.R demo     --out demo.csv [--items 2000] [--labels 200] [--seed 1]

Input is long CSV, one row per item and system: item,system,judge,human (human blank if unlabelled).

Columns:    --item --system --judge --human --prob NAME   override column names
            --cluster NAME     rows that are not independent (conversation, document, template)
            --segment NAME     also compare inside each value of this column
Scores:     --score-range L,H  scale of the human label     --judge-range L,H  scale of the judge
            --direction higher|lower
Labels:     --labelling auto|random|judge|prob   how rows were chosen for human review
Estimate:   --calibration linear|isotonic|identity|off   --folds 10   --seed 1
Decision:   --margin 0  --alpha 0.05  --min-labels 30  --anytime N (safe to peek, tightest at N labels)
Planning:   --power 0.8  --assume-gain 0  --human-cost 1  --judge-cost 0.01
Sampling:   --labels N (expected new items)  --mix 0.5 (share of budget spread uniformly)
Output:     --json  --out FILE

Exit codes: 0 better or non inferior, 1 bad input, 2 worse, 3 unresolved or blocked."

fail <- function(...) {
  stop(structure(class = c("debiaser_error", "error", "condition"),
                 list(message = paste0(...), call = NULL)))
}

# ---------------------------------------------------------------- options

parse_options <- function(args) {
  if (!length(args) || args[1] %in% c("--help", "help")) return(list(command = "help"))
  command <- args[1]
  if (!command %in% COMMANDS) fail("unknown command '", command, "', expected one of: ", paste(COMMANDS, collapse = ", "))
  opt <- DEFAULTS
  i <- 2L
  while (i <= length(args)) {
    arg <- args[i]
    if (!startsWith(arg, "--")) fail("unexpected argument '", arg, "'")
    body <- substring(arg, 3L)
    eq <- regexpr("=", body, fixed = TRUE)
    name <- if (eq > 0L) substr(body, 1L, eq - 1L) else body
    if (!name %in% names(DEFAULTS)) fail("unknown option --", name)
    if (name %in% FLAG_OPTIONS) {
      if (eq > 0L) fail("--", name, " takes no value")
      opt[[name]] <- TRUE
    } else {
      if (eq > 0L) {
        value <- substring(body, eq + 1L)
      } else {
        i <- i + 1L
        if (i > length(args)) fail("--", name, " needs a value")
        value <- args[i]
      }
      if (name %in% NUMERIC_OPTIONS) {
        number <- suppressWarnings(as.numeric(value))
        if (is.na(number) || !is.finite(number)) fail("--", name, " needs a finite number, got '", value, "'")
        value <- number
      }
      opt[[name]] <- value
    }
    i <- i + 1L
  }
  if (isTRUE(opt$help)) return(list(command = "help"))
  for (name in c("score-range", "judge-range")) {
    if (!is.null(opt[[name]])) opt[[name]] <- parse_range(opt[[name]], name)
  }
  validate_options(opt)
  opt$command <- command
  opt
}

parse_range <- function(text, name) {
  parts <- suppressWarnings(as.numeric(strsplit(text, ",", fixed = TRUE)[[1]]))
  if (length(parts) != 2L || anyNA(parts) || !all(is.finite(parts)) || parts[1] >= parts[2]) {
    fail("--", name, " needs LOW,HIGH with LOW < HIGH, got '", text, "'")
  }
  parts
}

validate_options <- function(opt) {
  choice <- function(name, allowed) {
    if (!opt[[name]] %in% allowed) fail("--", name, " must be one of: ", paste(allowed, collapse = ", "))
  }
  choice("labelling", c("auto", "random", "judge", "prob"))
  choice("calibration", c("linear", "isotonic", "identity", "off"))
  choice("direction", c("higher", "lower"))
  between <- function(name, low, high) {
    if (opt[[name]] <= low || opt[[name]] >= high) fail("--", name, " must be between ", low, " and ", high)
  }
  between("alpha", 0, 0.5)
  between("power", 0.5, 1)
  if (opt$mix <= 0 || opt$mix > 1) fail("--mix must be above 0 and at most 1")
  if (opt$margin < 0) fail("--margin is a tolerated loss and cannot be negative")
  if (opt$folds < 2 || opt$folds != round(opt$folds)) fail("--folds must be a whole number of at least 2")
  if (opt$`min-labels` < 10) fail("--min-labels below 10 cannot support these intervals")
  if (opt$anytime < 0) fail("--anytime must be a positive label count")
  if (opt$`human-cost` <= 0 || opt$`judge-cost` <= 0) fail("--human-cost and --judge-cost must be positive")
  invisible(TRUE)
}

# ---------------------------------------------------------------- input

read_table <- function(path) {
  if (is.null(path)) fail("--input is required")
  if (path == "-") {
    source_con <- file("stdin", open = "r", encoding = "UTF-8")
  } else {
    if (!file.exists(path)) fail("input file not found: ", path)
    source_con <- file(path, open = "r", encoding = "UTF-8-BOM")
  }
  on.exit(close(source_con), add = TRUE)
  raw <- withCallingHandlers(
    tryCatch(
      utils::read.csv(source_con, colClasses = "character", check.names = FALSE, na.strings = character(0),
                      strip.white = TRUE, fill = FALSE, comment.char = "", quote = "\""),
      error = function(e) fail("cannot parse CSV: ", conditionMessage(e))),
    warning = function(w) {
      if (grepl("EOF within quoted string|invalid input", conditionMessage(w))) fail("cannot parse CSV: ", conditionMessage(w))
      invokeRestart("muffleWarning")
    })
  if (!nrow(raw)) fail("input has no data rows")
  if (anyDuplicated(names(raw))) fail("duplicate column name: ", names(raw)[anyDuplicated(names(raw))])
  raw
}

need_column <- function(raw, name, role) {
  if (!name %in% names(raw)) {
    fail("no column '", name, "' for ", role, ", found: ", paste(names(raw), collapse = ", "))
  }
  raw[[name]]
}

parse_scores <- function(text, name) {
  key <- tolower(text)
  blank <- key %in% c("", "na", "nan", "null", "none")
  key[key %in% c("true", "pass", "yes")] <- "1"
  key[key %in% c("false", "fail", "no")] <- "0"
  value <- suppressWarnings(as.numeric(key))
  bad <- which(!blank & !is.finite(value))
  if (length(bad)) fail("column '", name, "' data row ", bad[1], ": cannot read '", text[bad[1]], "' as a score")
  value[blank] <- NA_real_
  value
}

check_range <- function(values, range, name) {
  bad <- which(!is.na(values) & (values < range[1] | values > range[2]))
  if (length(bad)) {
    fail("column '", name, "' data row ", bad[1], ": value ", values[bad[1]],
         " is outside the range ", range[1], " to ", range[2])
  }
}

resolve_ranges <- function(human, judge, opt) {
  score <- opt$`score-range`
  judged <- opt$`judge-range`
  seen <- human[!is.na(human)]
  if (is.null(score)) {
    if (length(seen) && all(seen %in% c(0, 1))) {
      score <- c(0, 1)
    } else {
      score <- range(c(seen, if (is.null(judged)) judge), na.rm = TRUE, finite = TRUE)
      if (!length(seen) && all(judge[!is.na(judge)] >= 0 & judge[!is.na(judge)] <= 1)) score <- c(0, 1)
      if (score[1] >= score[2]) fail("every score is identical, pass --score-range LOW,HIGH")
    }
  }
  if (is.null(judged)) {
    outside <- any(judge < score[1] | judge > score[2], na.rm = TRUE)
    if (outside) {
      fail("judge scores fall outside the human scale ", score[1], " to ", score[2],
           ", pass --judge-range LOW,HIGH (for example --judge-range 1,10)")
    }
    judged <- score
  }
  check_range(human, score, opt$human)
  check_range(judge, judged, opt$judge)
  list(score = score, judge = judged)
}

load_scores <- function(raw, opt) {
  item <- need_column(raw, opt$item, "--item")
  system <- need_column(raw, opt$system, "--system")
  judge <- parse_scores(need_column(raw, opt$judge, "--judge"), opt$judge)
  human <- parse_scores(need_column(raw, opt$human, "--human"), opt$human)
  for (column in list(item, system)) {
    if (any(column == "")) fail("blank item or system at data row ", which(column == "")[1])
  }
  repeated <- anyDuplicated(data.frame(item, system))
  if (repeated) {
    fail("item '", item[repeated], "' appears twice for system '", system[repeated],
         "' (data row ", repeated, "), average repeated judgements first")
  }
  if (all(is.na(judge))) fail("column '", opt$judge, "' has no scores")
  ranges <- resolve_ranges(human, judge, opt)
  scaled <- ranges$score[1] + (judge - ranges$judge[1]) / diff(ranges$judge) * diff(ranges$score)
  cluster <- if (is.null(opt$cluster)) item else need_column(raw, opt$cluster, "--cluster")
  if (any(cluster == "")) fail("blank cluster at data row ", which(cluster == "")[1])
  segment <- if (is.null(opt$segment)) rep("", nrow(raw)) else need_column(raw, opt$segment, "--segment")
  segment[segment == "" & !is.null(opt$segment)] <- "(blank)"
  data <- data.frame(item, system, cluster, segment, judge = scaled, human, labelled = !is.na(human),
                     stringsAsFactors = FALSE)
  # Radix sort is locale free, so folds do not depend on LC_COLLATE or on input row order.
  data$cluster_id <- match(cluster, sort(unique(cluster), method = "radix"))
  attr(data, "score_range") <- ranges$score
  data
}

# ---------------------------------------------------------------- label design

judge_bins <- function(judge) {
  values <- sort(unique(judge[!is.na(judge)]))
  if (length(values) <= MAX_DISCRETE_BINS) {
    bin <- match(judge, values)
  } else {
    cuts <- unique(stats::quantile(judge, seq(0, 1, length.out = CONTINUOUS_BINS + 1L), na.rm = TRUE, names = FALSE))
    bin <- findInterval(judge, cuts, rightmost.closed = TRUE, all.inside = TRUE)
  }
  bin[is.na(bin)] <- 0L
  bin
}

assign_inclusion <- function(data, raw, opt) {
  mode <- opt$labelling
  has_prob <- opt$prob %in% names(raw)
  if (mode == "auto") mode <- if (has_prob) "prob" else "random"
  data$inclusion <- NA_real_
  blocked <- list()
  if (mode == "prob") {
    text <- need_column(raw, opt$prob, "--prob")
    value <- suppressWarnings(as.numeric(text))
    bad <- which(data$labelled & (is.na(value) | value <= 0 | value > 1))
    if (length(bad)) {
      fail("data row ", bad[1], " has a human label but '", opt$prob, "' is '", text[bad[1]],
           "', it must be above 0 and at most 1")
    }
    data$inclusion <- value
  } else {
    for (rows in split(seq_len(nrow(data)), data$system)) {
      if (mode == "random") {
        data$inclusion[rows] <- mean(data$labelled[rows])
      } else {
        bins <- judge_bins(data$judge[rows])
        counts <- tapply(data$labelled[rows], bins, sum)
        data$inclusion[rows] <- as.numeric(tapply(data$labelled[rows], bins, mean)[as.character(bins)])
        if (any(counts < MIN_LABELS_PER_JUDGE_BIN)) blocked[[data$system[rows[1]]]] <- "no_label_overlap"
      }
    }
  }
  data$weight <- ifelse(data$labelled, 1 / data$inclusion, 0)
  attr(data, "labelling") <- mode
  attr(data, "design_blocks") <- blocked
  data
}

# Probability of an imbalance this large between labelled rows and the whole pool if labels were
# drawn the way the design claims.
balance_pvalue <- function(x, weight, cluster, uniform) {
  labelled <- weight > 0
  n <- sum(labelled)
  total <- length(x)
  if (n == 0L || n == total || length(unique(x)) < 2L) return(1)
  two_valued <- length(unique(x)) == 2L
  if (two_valued) {
    hits <- x == max(x)
    if (uniform && !anyDuplicated(cluster)) {
      seen <- sum(hits & labelled)
      low <- stats::phyper(seen, sum(hits), total - sum(hits), n)
      high <- stats::phyper(seen - 1, sum(hits), total - sum(hits), n, lower.tail = FALSE)
      return(min(1, 2 * min(low, high)))
    }
    if (n * min(mean(hits), 1 - mean(hits)) < 5) return(1)
  }
  centred <- x - mean(x)
  share <- weight / sum(weight)
  gap <- sum(share * centred)
  effective <- 1 / sum(share^2)
  analytic <- mean(centred^2) * max(0, 1 / effective - 1 / total)
  sandwich <- sum(rowsum((share - 1 / total) * centred, cluster)^2)
  2 * stats::pnorm(-abs(gap) / sqrt(max(analytic, sandwich)))
}

selection_check <- function(data, rows) {
  if (attr(data, "labelling") == "judge") return(1)
  judge <- data$judge[rows]
  missing <- is.na(judge)
  uniform <- attr(data, "labelling") == "random"
  filled <- ifelse(missing, mean(judge, na.rm = TRUE), judge)
  p_score <- balance_pvalue(filled, data$weight[rows], data$cluster_id[rows], uniform)
  p_missing <- balance_pvalue(as.numeric(missing), data$weight[rows], data$cluster_id[rows], uniform)
  min(1, 2 * min(p_score, p_missing))
}

# ---------------------------------------------------------------- calibration

weighted_isotonic <- function(x, y, w) {
  knots <- sort(unique(x))
  group <- match(x, knots)
  mass <- as.numeric(rowsum(w, group))
  level <- as.numeric(rowsum(w * y, group)) / mass
  block_level <- block_mass <- numeric(length(knots))
  block_size <- integer(length(knots))
  top <- 0L
  for (k in seq_along(knots)) {
    top <- top + 1L
    block_level[top] <- level[k]
    block_mass[top] <- mass[k]
    block_size[top] <- 1L
    while (top > 1L && block_level[top - 1L] >= block_level[top]) {
      joined <- block_mass[top - 1L] + block_mass[top]
      block_level[top - 1L] <- (block_level[top - 1L] * block_mass[top - 1L] + block_level[top] * block_mass[top]) / joined
      block_mass[top - 1L] <- joined
      block_size[top - 1L] <- block_size[top - 1L] + block_size[top]
      top <- top - 1L
    }
  }
  list(knots = knots, fitted = rep(block_level[seq_len(top)], block_size[seq_len(top)]))
}

# Learns human label from judge score. Rows with no judge score get their own mean, so a judge that
# refuses or times out on hard items is modelled instead of silently dropped.
fit_calibrator <- function(judge, human, weight, method, score_range) {
  fallback <- if (length(human)) sum(weight * human) / sum(weight) else mean(score_range)
  absent <- is.na(judge)
  absent_mean <- if (sum(absent) >= 3L) sum(weight[absent] * human[absent]) / sum(weight[absent]) else fallback
  x <- judge[!absent]
  y <- human[!absent]
  w <- weight[!absent]
  flat <- length(x) < 3L || length(unique(x)) < 2L
  level <- if (length(y)) sum(w * y) / sum(w) else fallback
  slope <- 0
  curve <- NULL
  if (method == "identity") {
    return(function(z) ifelse(is.na(z), absent_mean, z))
  }
  if (method == "linear" && !flat) {
    centre <- sum(w * x) / sum(w)
    slope <- sum(w * (x - centre) * (y - level)) / sum(w * (x - centre)^2)
    level <- level - slope * centre
  }
  if (method == "isotonic" && !flat) curve <- weighted_isotonic(x, y, w)
  function(z) {
    out <- if (is.null(curve)) level + slope * z else stats::approx(curve$knots, curve$fitted, xout = z, rule = 2)$y
    out <- pmin(pmax(out, score_range[1]), score_range[2])
    out[is.na(z)] <- absent_mean
    out
  }
}

assign_folds <- function(data, folds, seed) {
  RNGkind("Mersenne-Twister", "Inversion", "Rejection")
  set.seed(seed)
  clusters <- max(data$cluster_id)
  has_label <- logical(clusters)
  has_label[data$cluster_id[data$labelled]] <- TRUE
  fold <- integer(clusters)
  for (members in list(which(has_label), which(!has_label))) {
    if (length(members)) fold[members[sample.int(length(members))]] <- rep_len(seq_len(folds), length(members))
  }
  fold[data$cluster_id]
}

# Every row is predicted by a model that never saw a label from its own cluster.
cross_fit <- function(data, opt) {
  score_range <- attr(data, "score_range")
  fold <- assign_folds(data, opt$folds, opt$seed)
  data$predicted <- mean(score_range)
  for (rows in split(seq_len(nrow(data)), data$system)) {
    for (k in unique(fold[rows])) {
      train <- rows[fold[rows] != k & data$labelled[rows]]
      test <- rows[fold[rows] == k]
      model <- fit_calibrator(data$judge[train], data$human[train], data$weight[train], opt$calibration, score_range)
      data$predicted[test] <- model(data$judge[test])
    }
  }
  data
}

# ---------------------------------------------------------------- estimation

# theta = mean(prediction over all rows) + weighted mean(human - prediction over labelled rows)
estimate_mean <- function(data, rows, predicted = data$predicted[rows]) {
  weight <- data$weight[rows]
  labelled <- data$labelled[rows]
  share <- if (any(labelled)) weight / sum(weight) else weight
  residual <- ifelse(labelled, data$human[rows] - predicted, 0)
  correction <- if (any(labelled)) sum(share * residual) else NA_real_
  list(
    value = mean(predicted) + correction,
    cluster = data$cluster_id[rows],
    from_judge = (predicted - mean(predicted)) / length(rows),
    from_labels = if (any(labelled)) share * (residual - correction) else share,
    effective_labels = if (any(labelled)) 1 / sum(share^2) else 0,
    labelled_clusters = length(unique(data$cluster_id[rows][labelled])),
    rows = length(rows),
    labels = sum(labelled)
  )
}

judge_mean <- function(data, rows) {
  rows <- rows[!is.na(data$judge[rows])]
  value <- mean(data$judge[rows])
  list(value = value, cluster = data$cluster_id[rows], from_judge = (data$judge[rows] - value) / length(rows),
       from_labels = numeric(length(rows)), effective_labels = Inf,
       labelled_clusters = length(unique(data$cluster_id[rows])), rows = length(rows), labels = 0L)
}

judge_bias <- function(data, rows) {
  rows <- rows[data$labelled[rows] & !is.na(data$judge[rows])]
  if (length(rows) < 2L) return(NULL)
  share <- data$weight[rows] / sum(data$weight[rows])
  gap <- data$judge[rows] - data$human[rows]
  value <- sum(share * gap)
  list(value = value, cluster = data$cluster_id[rows], from_judge = numeric(length(rows)),
       from_labels = share * (gap - value), effective_labels = 1 / sum(share^2),
       labelled_clusters = length(unique(data$cluster_id[rows])), rows = length(rows), labels = length(rows))
}

# Variance of plus - minus. Contributions are summed inside each cluster first, which gives credit for
# pairing, handles partial overlap between systems and charges for correlated rows, all in one step.
contrast <- function(plus, minus = NULL, score_width) {
  parts <- list(plus)
  signs <- 1
  if (!is.null(minus)) {
    parts <- list(plus, minus)
    signs <- c(1, -1)
  }
  cluster <- unlist(lapply(parts, `[[`, "cluster"))
  judge_part <- unlist(Map(function(p, s) s * p$from_judge, parts, signs))
  label_part <- unlist(Map(function(p, s) s * p$from_labels, parts, signs))
  sums <- rowsum(cbind(judge_part, label_part), cluster)
  clusters <- min(vapply(parts, `[[`, 0, "labelled_clusters"))
  small_sample <- if (clusters > 1) clusters / (clusters - 1) else Inf
  from_labels <- sum(sums[, 2]^2) * small_sample
  total <- sum(rowSums(sums)^2) * small_sample
  effective <- min(vapply(parts, `[[`, 0, "effective_labels"))
  # 40 labels with no disagreement do not prove a perfect judge. Act as if two more had been seen.
  # The judge only means have infinite effective labels, so nothing is added to them.
  unseen <- PSEUDO_DISAGREEMENTS * score_width^2 / (effective * min(effective, clusters))
  list(
    value = sum(signs * vapply(parts, `[[`, 0, "value")),
    se = sqrt(total + unseen),
    judge_variance = sum(sums[, 1]^2),
    label_variance = from_labels + unseen,
    df = max(1, clusters - 1)
  )
}

critical_value <- function(alpha, df, labels = 0, anytime = 0) {
  fixed <- stats::qt(1 - alpha / 2, df)
  if (anytime <= 0) return(fixed)
  spread <- (-2 * log(alpha) + log(1 - 2 * log(alpha))) / anytime
  load <- max(1, labels) * spread
  max(fixed, sqrt(2 * (load + 1) / load * log(sqrt(load + 1) / alpha)))
}

interval <- function(result, alpha, labels = 0, anytime = 0, bounds = c(-Inf, Inf)) {
  half <- critical_value(alpha, result$df, labels, anytime) * result$se
  c(max(bounds[1], result$value - half), min(bounds[2], result$value + half))
}

verdict_for <- function(ci, sign, margin) {
  gain <- sort(sign * ci)
  if (gain[1] > 0) return("better")
  if (gain[1] > -margin) return("non_inferior")
  if (gain[2] < 0) return("worse")
  "unresolved"
}

# ---------------------------------------------------------------- planning

plan_labels <- function(result, labels, rows, alpha, opt) {
  room <- opt$margin + opt$`assume-gain`
  if (room <= 0) return(list(available = FALSE, reason = "set --margin or --assume-gain to plan a sample size"))
  crit <- if (opt$anytime > 0) critical_value(alpha, Inf, opt$anytime, opt$anytime) else stats::qnorm(1 - alpha / 2)
  target <- (room / (crit + stats::qnorm(opt$power)))^2
  label_unit <- result$label_variance * labels
  judge_unit <- result$judge_variance * rows
  ch <- opt$`human-cost`
  cj <- opt$`judge-cost`
  spare <- target - judge_unit / rows
  need <- if (spare > 0) ceiling(label_unit / spare) else Inf
  human_only <- ceiling((label_unit + judge_unit) / target)
  pull <- sqrt(label_unit * ch) + sqrt(judge_unit * cj)
  best_labels <- ceiling(sqrt(label_unit / ch) * pull / target)
  best_rows <- ceiling(sqrt(judge_unit / cj) * pull / target)
  mixed_cost <- best_labels * ch + best_rows * cj
  human_cost <- human_only * ch
  judge_helps <- best_rows > best_labels && mixed_cost < human_cost
  list(
    available = TRUE, target_se = sqrt(target), current_se = result$se,
    labels_now = labels, judged_now = rows,
    labels_needed_with_current_pool = if (need <= rows) max(need, opt$`min-labels`) else NA_real_,
    cheapest_labels = if (judge_helps) best_labels else human_only,
    cheapest_judged = if (judge_helps) best_rows else 0,
    cheapest_cost = if (judge_helps) mixed_cost else human_cost,
    human_only_labels = human_only, human_only_cost = human_cost,
    judge_worth_using = judge_helps
  )
}

# ---------------------------------------------------------------- analysis

describe_system <- function(data, rows, alpha, opt) {
  score_range <- attr(data, "score_range")
  width <- diff(score_range)
  name <- data$system[rows[1]]
  estimate <- estimate_mean(data, rows)
  selection_p <- selection_check(data, rows)
  blocked <- NULL
  if (estimate$labelled_clusters < opt$`min-labels`) {
    blocked <- "too_few_labels"
  } else if (!is.null(attr(data, "design_blocks")[[name]])) {
    blocked <- attr(data, "design_blocks")[[name]]
  } else if (selection_p < SELECTION_P_THRESHOLD) {
    blocked <- "labels_not_representative"
  }
  out <- list(
    system = name, rows = length(rows), labels = estimate$labels, judge_missing = sum(is.na(data$judge[rows])),
    judge_only = if (all(is.na(data$judge[rows]))) NA_real_ else judge_mean(data, rows)$value,
    human_only = NA_real_, debiased = NA_real_, low = NA_real_, high = NA_real_,
    judge_bias = NA_real_, labels_worth = NA_real_, selection_p = selection_p, blocked = blocked
  )
  if (estimate$labelled_clusters >= 2L) {
    combined <- contrast(estimate, score_width = width)
    ci <- interval(combined, alpha, estimate$labels, opt$anytime, score_range)
    human <- estimate_mean(data, rows, numeric(length(rows)))
    out$human_only <- human$value
    out$debiased <- min(max(combined$value, score_range[1]), score_range[2])
    out$low <- ci[1]
    out$high <- ci[2]
    out$labels_worth <- estimate$labels * (contrast(human, score_width = width)$se / combined$se)^2
    bias <- judge_bias(data, rows)
    if (!is.null(bias)) out$judge_bias <- bias$value
  }
  out
}

compare_rows <- function(data, rows, baseline, candidate, alpha, opt) {
  width <- diff(attr(data, "score_range"))
  plus <- estimate_mean(data, rows[data$system[rows] == candidate])
  minus <- estimate_mean(data, rows[data$system[rows] == baseline])
  if (min(plus$labelled_clusters, minus$labelled_clusters) < 2L) return(NULL)
  result <- contrast(plus, minus, width)
  labels <- min(plus$labels, minus$labels)
  list(result = result, ci = interval(result, alpha, labels, opt$anytime, c(-width, width)), labels = labels,
       labelled_clusters = min(plus$labelled_clusters, minus$labelled_clusters),
       rows = min(plus$rows, minus$rows))
}

compare_systems <- function(data, baseline, candidate, alpha, systems, opt) {
  sign <- if (opt$direction == "higher") 1 else -1
  width <- diff(attr(data, "score_range"))
  rows <- which(data$system %in% c(baseline, candidate))
  base_rows <- rows[data$system[rows] == baseline]
  cand_rows <- rows[data$system[rows] == candidate]
  blocks <- unique(c(systems[[baseline]]$blocked, systems[[candidate]]$blocked))
  shared <- length(intersect(data$item[base_rows], data$item[cand_rows]))
  out <- list(baseline = baseline, candidate = candidate, difference = NA_real_, low = NA_real_, high = NA_real_,
              verdict = "blocked", blocked = blocks, paired_items = shared,
              judge_only = NULL, human_only = NULL, judge_favours_candidate = NULL,
              judge_misleads = FALSE, segments = list(), plan = NULL)

  if (!all(is.na(data$judge[base_rows])) && !all(is.na(data$judge[cand_rows]))) {
    naive <- contrast(judge_mean(data, cand_rows), judge_mean(data, base_rows), width)
    naive_ci <- interval(naive, alpha, bounds = c(-width, width))
    out$judge_only <- list(difference = naive$value, low = naive_ci[1], high = naive_ci[2],
                           verdict = verdict_for(naive_ci, sign, opt$margin))
  }
  main <- compare_rows(data, rows, baseline, candidate, alpha, opt)
  if (is.null(main)) return(out)
  out$difference <- main$result$value
  out$low <- main$ci[1]
  out$high <- main$ci[2]

  human <- contrast(estimate_mean(data, cand_rows, numeric(length(cand_rows))),
                    estimate_mean(data, base_rows, numeric(length(base_rows))), width)
  human_ci <- interval(human, alpha, main$labels, opt$anytime, c(-width, width))
  out$human_only <- list(difference = human$value, low = human_ci[1], high = human_ci[2])
  out$labels_worth <- main$labels * (human$se / main$result$se)^2

  cand_bias <- judge_bias(data, cand_rows)
  base_bias <- judge_bias(data, base_rows)
  if (!is.null(cand_bias) && !is.null(base_bias)) {
    tilt <- contrast(cand_bias, base_bias, width)
    tilt_ci <- interval(tilt, alpha, main$labels, opt$anytime)
    out$judge_favours_candidate <- list(difference = tilt$value, low = tilt_ci[1], high = tilt_ci[2],
                                        detected = tilt_ci[1] > 0 || tilt_ci[2] < 0)
  }
  out$plan <- plan_labels(main$result, main$labels, main$rows, alpha, opt)
  if (length(blocks)) return(out)

  out$verdict <- verdict_for(main$ci, sign, opt$margin)
  if (!is.null(opt$segment)) out$segments <- compare_segments(data, rows, baseline, candidate, alpha, sign, opt)
  hurt <- vapply(out$segments, function(s) identical(s$verdict, "worse"), NA)
  if (any(hurt) && out$verdict != "worse") out$verdict <- "segment_worse"
  passes <- c("better", "non_inferior")
  if (!is.null(out$judge_only)) {
    out$judge_misleads <- (out$judge_only$verdict %in% passes && !out$verdict %in% passes) ||
      (out$judge_only$verdict == "worse" && out$verdict %in% passes)
  }
  out
}

compare_segments <- function(data, rows, baseline, candidate, alpha, sign, opt) {
  names_found <- sort(unique(data$segment[rows]), method = "radix")
  share <- alpha / length(names_found)
  lapply(names_found, function(name) {
    inside <- rows[data$segment[rows] == name]
    found <- compare_rows(data, inside, baseline, candidate, share, opt)
    out <- list(segment = name, labels = 0, difference = NA_real_, low = NA_real_, high = NA_real_,
                verdict = "too_few_labels")
    if (is.null(found)) return(out)
    out$labels <- found$labels
    if (found$labelled_clusters < opt$`min-labels`) return(out)
    out$difference <- found$result$value
    out$low <- found$ci[1]
    out$high <- found$ci[2]
    out$verdict <- verdict_for(found$ci, sign, opt$margin)
    out
  })
}

collect_warnings <- function(data, raw) {
  notes <- character(0)
  both <- data$labelled & !is.na(data$judge)
  if (sum(both) >= 50L && all(data$judge[both] == data$human[both])) {
    notes <- c(notes, "every human label equals the judge score, check that raters were blind to the judge")
  }
  missing <- mean(is.na(data$judge))
  if (missing > 0) {
    notes <- c(notes, sprintf("%.1f%% of rows have no judge score, they are kept and modelled as their own group", 100 * missing))
  }
  if ("label_request" %in% names(raw)) {
    unanswered <- sum(raw$label_request == "1" & !data$labelled)
    if (unanswered) {
      notes <- c(notes, sprintf("%d requested labels are blank, if raters skipped hard rows the estimate is biased", unanswered))
    }
  }
  flat <- vapply(split(data$judge, data$system), function(x) length(unique(x[!is.na(x)])) < 2L, NA)
  if (any(flat)) notes <- c(notes, paste0("judge gives one constant score for: ", paste(names(flat)[flat], collapse = ", ")))
  notes
}

prepare <- function(raw, opt) {
  cross_fit(assign_inclusion(load_scores(raw, opt), raw, opt), opt)
}

analyse <- function(raw, opt) {
  data <- prepare(raw, opt)
  present <- sort(unique(data$system), method = "radix")
  if (is.null(opt$baseline)) fail("--baseline is required, systems found: ", paste(present, collapse = ", "))
  if (!opt$baseline %in% present) fail("baseline '", opt$baseline, "' not found, systems: ", paste(present, collapse = ", "))
  candidates <- if (is.null(opt$candidate)) setdiff(present, opt$baseline) else opt$candidate
  if (!length(candidates)) fail("only one system in the file, nothing to compare")
  if (!all(candidates %in% present)) fail("candidate '", opt$candidate, "' not found, systems: ", paste(present, collapse = ", "))
  if (opt$baseline %in% candidates) fail("baseline and candidate are the same system")
  used <- c(opt$baseline, candidates)
  systems <- lapply(used, function(name) describe_system(data, which(data$system == name), opt$alpha, opt))
  names(systems) <- used
  alpha <- opt$alpha / length(candidates)
  comparisons <- lapply(candidates, function(name) compare_systems(data, opt$baseline, name, alpha, systems, opt))
  verdicts <- vapply(comparisons, `[[`, "", "verdict")
  exit_code <- if (any(verdicts %in% c("worse", "segment_worse"))) EXIT_WORSE else
    if (any(verdicts %in% c("unresolved", "blocked"))) EXIT_UNRESOLVED else EXIT_PASS
  keep <- data$system %in% used
  list(labelling = attr(data, "labelling"), calibration = opt$calibration, direction = opt$direction,
       alpha = opt$alpha, margin = opt$margin, anytime = opt$anytime, systems = unname(systems),
       comparisons = comparisons, warnings = as.list(collect_warnings(data[keep, ], raw[keep, , drop = FALSE])),
       exit_code = exit_code)
}

# ---------------------------------------------------------------- choosing what to label next

# Scales sizes so the capped probabilities add up to the budget.
spread_probability <- function(size, budget) {
  if (budget >= length(size)) return(rep(1, length(size)))
  probability <- numeric(length(size))
  capped <- logical(length(size))
  repeat {
    left <- budget - sum(capped)
    probability[capped] <- 1
    probability[!capped] <- left * size[!capped] / sum(size[!capped])
    over <- !capped & probability > 1
    if (!any(over)) return(probability)
    capped <- capped | over
  }
}

expected_disagreement <- function(data) {
  spread <- rep(1, nrow(data))
  for (rows in split(seq_len(nrow(data)), data$system)) {
    labelled <- data$labelled[rows]
    if (sum(labelled) < RESIDUAL_PRIOR_LABELS) next
    bins <- factor(judge_bins(data$judge[rows]))
    squared <- ifelse(labelled, (data$human[rows] - data$predicted[rows])^2, 0)
    overall <- sum(squared) / sum(labelled)
    if (overall <= 0) next
    total <- tapply(squared, bins, sum)
    count <- tapply(labelled, bins, sum)
    spread[rows] <- as.numeric(((total + RESIDUAL_PRIOR_LABELS * overall) / (count + RESIDUAL_PRIOR_LABELS))[bins])
  }
  spread
}

draw_label_sample <- function(raw, opt) {
  if (is.null(opt$labels) || opt$labels < 1) fail("sample needs --labels N, the expected number of new items to label")
  if (opt$labelling == "judge") fail("sample cannot extend --labelling judge, past inclusion probabilities are unknown")
  data <- prepare(raw, opt)
  previous <- ifelse(is.na(data$inclusion), NA_real_, data$inclusion)
  if (anyNA(previous)) {
    fail("'", opt$prob, "' is blank at data row ", which(is.na(previous))[1], ", sample needs it on every row to combine rounds")
  }
  items <- sort(unique(data$item), method = "radix")
  item_id <- match(data$item, items)
  rows_open <- rowsum(as.integer(!data$labelled), item_id)[, 1]
  size <- sqrt(rowsum(expected_disagreement(data), item_id)[, 1])
  open <- rows_open > 0
  if (!any(open)) fail("every row already has a human label")
  # Probabilities are set for every item, including labelled ones, because the combined inclusion
  # probability must be a function of the design and not of which rows happened to be drawn.
  budget <- min(opt$labels, sum(open)) * length(items) / sum(open)
  share <- opt$mix * rep(1 / length(items), length(items)) + (1 - opt$mix) * size / sum(size)
  probability <- spread_probability(share, budget)
  RNGkind("Mersenne-Twister", "Inversion", "Rejection")
  set.seed(opt$seed)
  drawn <- stats::runif(length(items)) < probability
  out <- raw
  out[[opt$prob]] <- formatC(1 - (1 - previous) * (1 - probability[item_id]), digits = 10, format = "g")
  out$label_request <- ifelse(drawn[item_id] & !data$labelled, "1", "0")
  list(table = out, items = length(unique(data$item[out$label_request == "1"])), rows = sum(out$label_request == "1"))
}

# ---------------------------------------------------------------- demo data

# The judge over rewards the candidate when it is wrong, the way a judge over rewards longer answers.
make_demo <- function(items, labels, seed) {
  if (items < 50 || labels < 1 || labels > items) fail("demo needs --items of at least 50 and --labels between 1 and --items")
  RNGkind("Mersenne-Twister", "Inversion", "Rejection")
  set.seed(seed)
  difficulty <- stats::rnorm(items)
  reviewed <- seq_len(items) %in% sample.int(items, labels)
  one <- function(system, shift, false_pass) {
    truth <- as.integer(stats::runif(items) < stats::plogis(shift - 1.2 * difficulty))
    judged <- as.integer(stats::runif(items) < ifelse(truth == 1L, 0.94, false_pass))
    data.frame(item = sprintf("q%05d", seq_len(items)), system = system,
               task = rep_len(c("qa", "summary", "code"), items), judge = judged,
               human = ifelse(reviewed, truth, ""), stringsAsFactors = FALSE)
  }
  rbind(one("prod", 1.15, 0.12), one("canary", 0.75, 0.48))
}

# ---------------------------------------------------------------- output

to_json <- function(x, indent = 0L) {
  pad <- strrep("  ", indent + 1L)
  end <- strrep("  ", indent)
  quoted <- function(s) {
    s <- enc2utf8(s)
    s <- gsub("\\", "\\\\", s, fixed = TRUE)
    s <- gsub("\"", "\\\"", s, fixed = TRUE)
    s <- gsub("\n", "\\n", s, fixed = TRUE)
    s <- gsub("\r", "\\r", s, fixed = TRUE)
    s <- gsub("\t", "\\t", s, fixed = TRUE)
    paste0("\"", gsub("[[:cntrl:]]", "", s), "\"")
  }
  if (is.null(x)) return("null")
  if (is.list(x)) {
    if (!length(x)) return("[]")
    values <- vapply(x, to_json, "", indent = indent + 1L)
    if (is.null(names(x))) return(paste0("[\n", paste0(pad, values, collapse = ",\n"), "\n", end, "]"))
    return(paste0("{\n", paste0(pad, vapply(names(x), quoted, ""), ": ", values, collapse = ",\n"), "\n", end, "}"))
  }
  if (length(x) != 1L) return(to_json(as.list(x), indent))
  if (is.na(x)) return("null")
  if (is.logical(x)) return(if (x) "true" else "false")
  if (is.numeric(x)) return(if (is.finite(x)) formatC(x, digits = 10, format = "g", width = 1) else "null")
  quoted(x)
}

number <- function(x, signed = FALSE) {
  if (is.null(x) || is.na(x)) return("n/a")
  sprintf(if (signed) "%+.4f" else "%.4f", x)
}

count_text <- function(x) if (is.na(x)) "n/a" else formatC(x, format = "d", big.mark = ",")

span_text <- function(x) sprintf("%s  [%s, %s]", number(x$difference, TRUE), number(x$low, TRUE), number(x$high, TRUE))

BLOCK_REASONS <- c(
  too_few_labels = "too few human labels, raise the label count or lower --min-labels knowingly",
  labels_not_representative = "labelled rows do not look like the pool, tell the tool how they were picked with --labelling or label_prob",
  no_label_overlap = "some judge score level has almost no human labels, label a few rows at every level"
)

render_text <- function(report) {
  lines <- sprintf("labelling: %s   calibration: %s   alpha: %g   margin: %g   direction: %s%s",
                   report$labelling, report$calibration, report$alpha, report$margin, report$direction,
                   if (report$anytime > 0) "   anytime valid" else "")
  lines <- c(lines, "", sprintf("%-20s %8s %7s %8s %8s %9s  %-18s %9s %8s", "system", "rows", "labels", "judge",
                                "human", "debiased", "interval", "bias", "worth"))
  for (s in report$systems) {
    lines <- c(lines, sprintf("%-20s %8s %7s %8s %8s %9s  %-18s %9s %8s", s$system, count_text(s$rows), count_text(s$labels),
                              number(s$judge_only), number(s$human_only), number(s$debiased),
                              sprintf("[%s, %s]", number(s$low), number(s$high)), number(s$judge_bias, TRUE),
                              count_text(round(s$labels_worth))))
  }
  for (cmp in report$comparisons) {
    lines <- c(lines, "", sprintf("%s vs %s: %s", cmp$candidate, cmp$baseline, toupper(cmp$verdict)),
               sprintf("  debiased    %s", span_text(cmp)))
    if (!is.null(cmp$human_only)) lines <- c(lines, sprintf("  human only  %s", span_text(cmp$human_only)))
    if (!is.null(cmp$judge_only)) {
      lines <- c(lines, sprintf("  judge only  %s  would say: %s", span_text(cmp$judge_only), cmp$judge_only$verdict))
    }
    if (!is.null(cmp$judge_favours_candidate)) {
      tilt <- cmp$judge_favours_candidate
      lines <- c(lines, sprintf("  judge tilt  %s%s", span_text(tilt), if (tilt$detected) "  the judge treats the two systems differently" else ""))
    }
    for (reason in cmp$blocked) lines <- c(lines, sprintf("  blocked: %s", BLOCK_REASONS[[reason]]))
    if (cmp$judge_misleads) lines <- c(lines, "  the judge alone would have led to a different decision")
    for (s in cmp$segments) {
      lines <- c(lines, sprintf("  segment %-18s %6s labels  %s  %s", s$segment, count_text(s$labels), span_text(s), s$verdict))
    }
    plan <- cmp$plan
    if (!is.null(plan) && plan$available) {
      lines <- c(lines, sprintf("  plan: target se %.4f, current se %.4f", plan$target_se, plan$current_se),
                 if (is.na(plan$labels_needed_with_current_pool))
                   "    current judged pool is too small for this margin, judge more items"
                 else sprintf("    with the %s items already judged: %s labels in total", count_text(plan$judged_now),
                              count_text(plan$labels_needed_with_current_pool)),
                 sprintf("    cheapest design: %s labels and %s judged items per system, cost %.2f",
                         count_text(plan$cheapest_labels), count_text(plan$cheapest_judged), plan$cheapest_cost),
                 sprintf("    human labels only: %s labels, cost %.2f", count_text(plan$human_only_labels), plan$human_only_cost))
    }
  }
  if (length(report$warnings)) lines <- c(lines, "", paste0("warning: ", unlist(report$warnings)))
  paste(lines, collapse = "\n")
}

write_atomically <- function(path, writer) {
  partial <- paste0(path, ".partial")
  on.exit(if (file.exists(partial)) unlink(partial), add = TRUE)
  tryCatch(suppressWarnings(writer(partial)), error = function(e) fail("cannot write ", path, ": ", conditionMessage(e)))
  if (!suppressWarnings(file.rename(partial, path))) fail("cannot write ", path)
}

write_table <- function(table, path) {
  save <- function(target) utils::write.csv(table, target, row.names = FALSE, na = "", fileEncoding = "UTF-8")
  if (is.null(path)) save(stdout()) else write_atomically(path, save)
}

main <- function(args = commandArgs(trailingOnly = TRUE)) {
  opt <- parse_options(args)
  if (opt$command == "help") {
    cat(USAGE, "\n", sep = "")
    return(EXIT_PASS)
  }
  if (opt$command == "demo") {
    write_table(make_demo(opt$items, if (is.null(opt$labels)) 200 else opt$labels, opt$seed), opt$out)
    return(EXIT_PASS)
  }
  raw <- read_table(opt$input)
  if (opt$command == "sample") {
    drawn <- draw_label_sample(raw, opt)
    write_table(drawn$table, opt$out)
    message(sprintf("requested labels on %d items (%d rows)", drawn$items, drawn$rows))
    return(EXIT_PASS)
  }
  report <- analyse(raw, opt)
  text <- if (opt$json) to_json(report) else render_text(report)
  if (is.null(opt$out)) cat(text, "\n", sep = "") else write_atomically(opt$out, function(p) writeLines(text, p, useBytes = TRUE))
  report$exit_code
}

if (sys.nframe() == 0L) {
  status <- tryCatch(main(), debiaser_error = function(e) {
    message("error: ", conditionMessage(e))
    EXIT_ERROR
  })
  quit(save = "no", status = status)
}
