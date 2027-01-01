#!/usr/bin/env Rscript
# Run from this folder: Rscript LlmJudgeDebiaserTest.R [replications]

source("LlmJudgeDebiaser.R")

passed <- 0L
failed <- 0L
check <- function(label, condition) {
  ok <- isTRUE(condition)
  if (ok) passed <<- passed + 1L else failed <<- failed + 1L
  cat(if (ok) "ok    " else "FAIL  ", label, "\n", sep = "")
}
near <- function(a, b, tolerance = 1e-9) length(a) == length(b) && all(abs(a - b) < tolerance)
fails_with <- function(pattern, expr) {
  tryCatch({ expr; FALSE }, debiaser_error = function(e) grepl(pattern, conditionMessage(e)))
}
options_for <- function(...) parse_options(c("estimate", "--baseline", "a", ...))
frame <- function(...) data.frame(..., check.names = FALSE, stringsAsFactors = FALSE)
as_text <- function(table) { table[] <- lapply(table, function(x) ifelse(is.na(x), "", as.character(x))); table }

# Two systems on shared items. The judge is harsher on a and more generous to b.
simulate <- function(items, labels, design = "random", group = 1L, scale = "binary") {
  groups <- ceiling(items / group)
  topic <- rep(stats::rnorm(groups, sd = if (group > 1L) 1 else 0), each = group)[seq_len(items)]
  hard <- stats::rnorm(items)
  one <- function(name, shift, lenient) {
    chance <- stats::plogis(shift - hard - topic)
    truth <- as.integer(stats::runif(items) < chance)
    if (scale == "binary") {
      judge <- as.integer(stats::runif(items) < ifelse(truth == 1L, 0.92, lenient))
    } else {
      judge <- pmin(10, pmax(1, round(5 + 3 * truth + lenient * 3 + stats::rnorm(items))))
    }
    frame(item = sprintf("i%06d", seq_len(items)), system = name, judge = judge, human = truth,
          truth = truth, conversation = sprintf("c%05d", rep(seq_len(groups), each = group)[seq_len(items)]))
  }
  table <- rbind(one("a", 1, 0.1), one("b", 0.7, 0.45))
  if (design == "random") {
    chosen <- if (group > 1L) {
      table$conversation %in% sprintf("c%05d", sample.int(groups, ceiling(labels / group)))
    } else table$item %in% sprintf("i%06d", sample.int(items, labels))
  } else if (design == "judge") {
    low <- table$judge == min(table$judge)
    rate <- labels / items
    chosen <- stats::runif(nrow(table)) < ifelse(low, pmin(1, 3 * rate), rate / 2)
  } else if (design == "prob") {
    size <- stats::runif(items, 0.3, 1.7) * ifelse(hard > 0, 1.5, 0.6)
    probability <- pmin(1, labels * size / sum(size))
    table$label_prob <- rep(probability, 2)
    chosen <- rep(stats::runif(items) < probability, 2)
  }
  table$human[!chosen] <- NA
  table
}
# True difference of the process that generated the items, by numerical integration.
true_gap <- function(topic_sd = 0) {
  average <- function(shift) stats::integrate(function(z) stats::plogis(shift - z * sqrt(1 + topic_sd^2)) * stats::dnorm(z), -10, 10)$value
  average(0.7) - average(1)
}

# ---------------------------------------------------------------- options and input
check("rejects unknown option", fails_with("unknown option", parse_options(c("estimate", "--nope", "1"))))
check("rejects missing value", fails_with("needs a value", parse_options(c("estimate", "--alpha"))))
check("rejects non numeric value", fails_with("finite number", parse_options(c("estimate", "--alpha", "x"))))
check("accepts --name=value", parse_options(c("estimate", "--alpha=0.1"))$alpha == 0.1)
check("parses ranges", near(parse_options(c("estimate", "--judge-range", "1,10"))$`judge-range`, c(1, 10)))
check("rejects reversed range", fails_with("LOW < HIGH", parse_options(c("estimate", "--judge-range", "10,1"))))

small <- frame(item = c("1", "1", "2", "2"), system = c("a", "b", "a", "b"), judge = c("1", "0", "1", "1"), human = c("pass", "FALSE", "", "NA"))
loaded <- load_scores(small, options_for())
check("reads pass, false and blank labels", identical(loaded$human, c(1, 0, NA, NA)))
check("rejects duplicate item and system", fails_with("appears twice", load_scores(rbind(small, small[1, ]), options_for())))
bad <- small; bad$judge[3] <- "maybe"
check("reports the row of a bad score", fails_with("data row 3", load_scores(bad, options_for())))
wide <- small; wide$judge <- c("7", "9", "3", "4")
check("refuses a silent scale mismatch", fails_with("--judge-range", load_scores(wide, options_for())))
check("maps the judge scale", near(load_scores(wide, options_for("--judge-range", "1,10"))$judge[1], 6 / 9))
check("names missing columns", fails_with("no column 'judge'", load_scores(small[, c("item", "system", "human")], options_for())))

path <- tempfile(fileext = ".csv")
writeBin(c(as.raw(c(0xEF, 0xBB, 0xBF)), charToRaw("item,system,judge,human\n1,a,1,1\n")), path)
check("reads a byte order mark", identical(names(read_table(path)), c("item", "system", "judge", "human")))
writeLines(c("item,system,judge,human", "1,a,1"), path)
check("rejects short rows", fails_with("cannot parse", read_table(path)))

# ---------------------------------------------------------------- building blocks
fit <- weighted_isotonic(c(1, 2, 3, 4), c(1, 3, 2, 4), c(1, 1, 3, 1))
check("isotonic pools violators by weight", near(fit$fitted, c(1, 2.25, 2.25, 4)))
set.seed(4)
x <- sample(1:40, 300, TRUE); y <- x / 40 + rnorm(300)
ours <- weighted_isotonic(x, y, rep(1, 300))
check("isotonic matches isoreg on tied data", near(ours$fitted, {
  reference <- stats::isoreg(x, y); tapply(reference$yf, sort(x), mean)
}, 1e-8))
probability <- spread_probability(c(100, 1, 1, 1), 2)
check("sampling probabilities cap at one and keep the budget", near(probability, c(1, 1 / 3, 1 / 3, 1 / 3)))
check("anytime width is never narrower than fixed", critical_value(0.05, 199, 200, 200) > critical_value(0.05, 199))

# ---------------------------------------------------------------- estimator identities
set.seed(7)
raw <- simulate(600, 600)
full <- analyse(as_text(raw), options_for())
truth_gap <- mean(raw$truth[raw$system == "b"]) - mean(raw$truth[raw$system == "a"])
check("fully labelled pool returns the human mean difference", near(full$comparisons[[1]]$difference, truth_gap, 1e-9))
set.seed(8)
raw <- simulate(1500, 200)
off <- analyse(as_text(raw), options_for("--calibration", "off"))
check("calibration off gives the human only estimate", abs(off$comparisons[[1]]$difference - off$comparisons[[1]]$human_only$difference) < 0.01)
first <- analyse(as_text(raw), options_for())
second <- analyse(as_text(raw[sample(nrow(raw)), ]), options_for())
check("row order does not change the answer", near(first$comparisons[[1]]$difference, second$comparisons[[1]]$difference, 1e-12))
noise <- raw; noise$judge <- sample(noise$judge)
useless <- analyse(as_text(noise), options_for())$comparisons[[1]]
check("a useless judge costs almost nothing", useless$labels_worth > 0.93 * useless$plan$labels_now || useless$labels_worth > 185)

# ---------------------------------------------------------------- failure modes
perfect <- frame(item = rep(sprintf("i%04d", 1:1000), 2), system = rep(c("a", "b"), each = 1000), judge = 1, human = 1)
perfect$judge[c(1:200, 1001:1200)] <- 0
perfect$human <- perfect$judge
perfect$human[!perfect$item %in% sprintf("i%04d", seq(1, 1000, 25))] <- NA
same <- analyse(as_text(perfect), options_for("--margin", "0.01"))
check("40 agreeing labels do not claim certainty", same$comparisons[[1]]$high > 0.05 && same$comparisons[[1]]$verdict == "unresolved")
check("unresolved exits 3", same$exit_code == EXIT_UNRESOLVED)
few <- raw; few$human[cumsum(!is.na(few$human)) > 210] <- NA
check("too few labels blocks", analyse(as_text(few), options_for())$comparisons[[1]]$blocked == "too_few_labels")
none <- raw; none$human <- NA
check("no labels at all blocks cleanly", analyse(as_text(none), options_for("--score-range", "0,1"))$exit_code == EXIT_UNRESOLVED)
picked <- raw; picked$human <- picked$truth; picked$human[picked$judge == 1 & runif(nrow(picked)) > 0.05] <- NA
check("labels picked by judge score are caught", analyse(as_text(picked), options_for())$comparisons[[1]]$blocked == "labels_not_representative")
check("declaring that design lifts the block", is.null(analyse(as_text(picked), options_for("--labelling", "judge"))$comparisons[[1]]$blocked))
onesided <- raw; onesided$human <- ifelse(onesided$judge == 0, onesided$truth, NA)
check("labelling only judge failures is refused", analyse(as_text(onesided), options_for("--labelling", "judge"))$comparisons[[1]]$blocked == "no_label_overlap")
check("missing probability on a label is an error", fails_with("must be above 0", analyse(cbind(as_text(raw), label_prob = ""), options_for())))

# ---------------------------------------------------------------- decisions and output
set.seed(11)
demo <- as_text(make_demo(3000, 1200, 3))
report <- analyse(demo, parse_options(c("estimate", "--baseline", "prod", "--margin", "0.02", "--segment", "task")))
main_result <- report$comparisons[[1]]
check("demo: judge says better, humans say worse", main_result$judge_only$verdict == "better" && main_result$verdict == "worse")
check("demo: misleading judge is flagged", main_result$judge_misleads && main_result$judge_favours_candidate$detected)
check("demo: exit code 2", report$exit_code == EXIT_WORSE)
check("demo: every segment is reported", length(main_result$segments) == 3L)
flipped <- analyse(demo, parse_options(c("estimate", "--baseline", "prod", "--direction", "lower")))
check("lower is better flips the verdict", flipped$comparisons[[1]]$verdict == "better" && flipped$exit_code == EXIT_PASS)
three <- rbind(demo, transform(demo[demo$system == "prod", ], system = "copy"))
check("every other system is compared by default", length(analyse(three, parse_options(c("estimate", "--baseline", "prod")))$comparisons) == 2L)
check("text report renders", grepl("canary vs prod: WORSE", render_text(report)))
check("json escapes", to_json(list(a = "q\"\\\n", b = NULL, c = NA_real_, d = list())) == "{\n  \"a\": \"q\\\"\\\\\\n\",\n  \"b\": null,\n  \"c\": null,\n  \"d\": []\n}")

drawn <- draw_label_sample(demo, parse_options(c("sample", "--labels", "300", "--seed", "5")))
asked <- drawn$table$label_request == "1"
check("sample asks for about the requested count", drawn$items > 230 && drawn$items < 370)
check("sample never asks for a labelled row", all(demo$human[asked] == ""))
check("sample asks for both systems on an item", all(table(drawn$table$item[asked]) == 2))
check("combined probabilities are valid", all(as.numeric(drawn$table$label_prob) > 1200 / 3000 & as.numeric(drawn$table$label_prob) <= 1))

# ---------------------------------------------------------------- coverage
given <- commandArgs(trailingOnly = TRUE)
replications <- if (length(given)) as.integer(given[1]) else 200L
measure <- function(target, make, arguments = character(0)) {
  set.seed(2024)
  rowMeans(vapply(seq_len(replications), function(r) {
    # analyse() reseeds the generator for its folds, so the simulation stream is saved around it.
    table <- as_text(make())
    stream <- .Random.seed
    cmp <- analyse(table, options_for("--seed", as.character(r), arguments))$comparisons[[1]]
    assign(".Random.seed", stream, envir = globalenv())
    c(cmp$low <= target && target <= cmp$high, cmp$high - cmp$low, cmp$human_only$high - cmp$human_only$low,
      cmp$judge_only$low <= target && target <= cmp$judge_only$high, cmp$difference - target, length(cmp$blocked) > 0)
  }, numeric(6)))
}
# Labels arrive in rounds and somebody looks after every round. Covered means right at every look.
measure_peeking <- function(target, arguments = character(0)) {
  set.seed(2025)
  mean(vapply(seq_len(replications), function(r) {
    table <- simulate(4000, 400)
    revealed <- unique(table$item[!is.na(table$human)])
    revealed <- sample(revealed)
    stream <- .Random.seed
    right <- vapply(seq(50, 400, 50), function(n) {
      partial <- table
      partial$human[!partial$item %in% revealed[seq_len(n)]] <- NA
      cmp <- analyse(as_text(partial), options_for(arguments))$comparisons[[1]]
      cmp$low <= target && target <= cmp$high
    }, NA)
    assign(".Random.seed", stream, envir = globalenv())
    all(right)
  }, NA))
}
gap <- true_gap()
two_rounds <- function() {
  start <- simulate(2000, 100)
  stream <- .Random.seed
  second <- draw_label_sample(as_text(start), parse_options(c("sample", "--labels", "150", "--seed", as.character(sample.int(1e6, 1)))))$table
  assign(".Random.seed", stream, envir = globalenv())
  ask <- second$label_request == "1"
  second$human[ask] <- second$truth[ask]
  second
}
# The judge is wrong on 2% of rows, so 100 labels show about two mistakes per system.
rare_mistakes <- function() {
  labelled <- sample.int(2000, 100)
  one <- function(name, rate) {
    truth <- as.integer(stats::runif(2000) < rate)
    human <- replace(truth, -labelled, NA)
    frame(item = as.character(1:2000), system = name, judge = ifelse(stats::runif(2000) < 0.02, 1 - truth, truth), human = human)
  }
  rbind(one("a", 0.97), one("b", 0.95))
}
jobs <- list(
  "random labels, n=200" = function() measure(gap, function() simulate(2000, 200)),
  "random labels, n=40" = function() measure(gap, function() simulate(2000, 40)),
  "1 to 10 judge, isotonic" = function() measure(gap, function() simulate(2000, 200, scale = "ten"), c("--judge-range", "1,10", "--calibration", "isotonic")),
  "labels chosen by judge score" = function() measure(gap, function() simulate(2000, 200, "judge"), c("--labelling", "judge")),
  "unequal known probabilities" = function() measure(gap, function() simulate(2000, 200, "prob")),
  "conversations of 5 turns" = function() measure(true_gap(1), function() simulate(2000, 300, group = 5L), c("--cluster", "conversation")),
  "two rounds through sample" = function() measure(gap, two_rounds),
  "rare judge mistakes, n=100" = function() measure(-0.02, rare_mistakes),
  "eight looks, fixed interval" = function() measure_peeking(gap),
  "eight looks, --anytime 200" = function() measure_peeking(gap, c("--anytime", "200"))
)
cores <- if (.Platform$OS.type == "windows") 1L else max(1L, min(length(jobs), parallel::detectCores(), na.rm = TRUE))
measured <- parallel::mclapply(jobs, function(job) job(), mc.cores = cores, mc.preschedule = FALSE)
slack <- 3.5 * sqrt(0.95 * 0.05 / replications)
for (label in names(jobs)) {
  m <- measured[[label]]
  if (!is.numeric(m)) {
    check(paste("coverage:", label), FALSE)
  } else if (length(m) == 1L) {
    cat(sprintf("      %-30s right at every look %.3f\n", label, m))
    if (grepl("anytime", label)) check(paste("coverage:", label), m > 0.95 - slack)
  } else {
    cat(sprintf("      %-30s covers %.3f  width %.3f (human only %.3f)  judge only covers %.3f  bias %+.4f  blocked %.3f\n",
                label, m[1], m[2], m[3], m[4], m[5], m[6]))
    check(paste("coverage:", label), m[1] > 0.95 - slack)
  }
}

cat(sprintf("\n%d passed, %d failed\n", passed, failed))
if (failed) quit(save = "no", status = 1L)
