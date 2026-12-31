import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path}
import java.util.zip.GZIPOutputStream
import scala.collection.mutable
import scala.collection.mutable.ArrayBuffer
import scala.util.Random

/** Plain main method, no test framework. Exits 1 when a check fails. */
object SparkWallClockAuditorTest {
  private val T0 = 1700000000000L
  private val work: Path = Files.createTempDirectory("spark-audit-test")
  private var checks = 0
  private var failures = 0

  private def check(name: String, ok: Boolean, detail: => String = ""): Unit = {
    checks += 1
    if (!ok) { failures += 1; println(s"FAIL $name $detail") }
  }
  private def same(name: String, got: Any, want: Any): Unit = check(name, got == want, s"got $got, want $want")

  private def fails(name: String, part: String)(body: => Any): Unit =
    try { body; check(name, ok = false, "did not fail") }
    catch { case e: BadInput => check(name, e.getMessage.contains(part), e.getMessage) }

  // ---- event log writer

  final case class T(stage: Int, partition: Int, launch: Long, finish: Long, host: String = "h1", ok: Boolean = true,
      attempt: Int = 0, cpu: Long = -1, gc: Long = 0, fetch: Long = 0, run: Long = -1, bytes: Long = 0, spill: Long = 0, spec: Boolean = false)
  final case class S(id: Int, n: Int, parents: Seq[Int], from: Long, to: Long, name: String = "stage")
  final case class J(id: Int, stages: Seq[Int], from: Long, to: Long, label: String = "query")
  final case class X(at: Long, id: String, cores: Int)

  private def log(end: Long, execs: Seq[X], jobs: Seq[J], stages: Seq[S], tasks: Seq[T]): Vector[String] = {
    def q(s: String) = "\"" + s + "\""
    val out = new ArrayBuffer[(Long, String)]()
    def ev(at: Long, name: String, body: String): Unit = out += ((at, s"""{"Event":"$name",$body}"""))
    ev(0, "SparkListenerLogStart", """"Spark Version":"4.0.0"""")
    ev(0, "SparkListenerApplicationStart", s""""App Name":"demo","App ID":"app-1","Timestamp":$T0""")
    for (x <- execs)
      if (x.cores > 0) ev(x.at, "SparkListenerExecutorAdded", s""""Timestamp":${T0 + x.at},"Executor ID":${q(x.id)},"Executor Info":{"Host":"h1","Total Cores":${x.cores}}""")
      else ev(x.at, "SparkListenerExecutorRemoved", s""""Timestamp":${T0 + x.at},"Executor ID":${q(x.id)}""")
    for (j <- jobs) {
      ev(j.from, "SparkListenerJobStart", s""""Job ID":${j.id},"Submission Time":${T0 + j.from},"Stage Infos":[],"Stage IDs":[${j.stages.mkString(",")}],"Properties":{"spark.job.description":${q(j.label)}}""")
      ev(j.to, "SparkListenerJobEnd", s""""Job ID":${j.id},"Completion Time":${T0 + j.to},"Job Result":{"Result":"JobSucceeded"}""")
    }
    for (s <- stages) {
      val info = s""""Stage ID":${s.id},"Stage Attempt ID":0,"Stage Name":${q(s.name + s.id)},"Number of Tasks":${s.n},"RDD Info":[{"x":"}]"}],"Parent IDs":[${s.parents.mkString(",")}],"Submission Time":${T0 + s.from}"""
      ev(s.from, "SparkListenerStageSubmitted", s""""Stage Info":{$info}""")
      ev(s.to, "SparkListenerStageCompleted", s""""Stage Info":{$info,"Completion Time":${T0 + s.to}}""")
    }
    for (t <- tasks) {
      val d = t.finish - t.launch
      val run = if (t.run >= 0) t.run else d
      ev(t.finish, "SparkListenerTaskEnd",
        s""""Stage ID":${t.stage},"Stage Attempt ID":0,"Task End Reason":{"Reason":${q(if (t.ok) "Success" else "ExceptionFailure")}},""" +
          s""""Task Info":{"Index":${t.partition},"Attempt":${t.attempt},"Partition ID":${t.partition},"Launch Time":${T0 + t.launch},"Executor ID":"1","Host":${q(t.host)},"Speculative":${t.spec},"Finish Time":${T0 + t.finish}},""" +
          s""""Task Metrics":{"Executor Run Time":$run,"Executor CPU Time":${(if (t.cpu >= 0) t.cpu else run) * 1000000L},"JVM GC Time":${t.gc},"Disk Bytes Spilled":${t.spill},""" +
          s""""Shuffle Read Metrics":{"Fetch Wait Time":${t.fetch},"Remote Bytes Read":${t.bytes}}}""")
    }
    ev(Long.MaxValue, "SparkListenerApplicationEnd", s""""Timestamp":${T0 + end}""")
    out.sortBy(_._1).map(_._2).toVector
  }

  private var files = 0
  private def write(lines: Seq[String], name: String = ""): Path = {
    files += 1
    Files.write(work.resolve(if (name.isEmpty) s"log$files" else name), lines.mkString("", "\n", "\n").getBytes(UTF_8))
  }
  private val Factors = Vector(0.5, 1.0, 2.0, 4.0)
  private def audit(lines: Seq[String], factors: Vector[Double] = Factors): Audit = Audit.of(EventLog.load(write(lines)), factors)

  // ---- an independent scheduler that steps one millisecond at a time

  final case class PlanStage(id: Int, parents: Seq[Int], lag: Int, durations: Vector[Int])
  final case class PlanJob(id: Int, gap: Int, stages: Vector[PlanStage])
  final case class Plan(jobs: Vector[PlanJob], tail: Int)

  private def randomPlan(r: Random): Plan = {
    var next = 0
    val jobs = Vector.tabulate(1 + r.nextInt(3)) { j =>
      val first = next
      val stages = Vector.tabulate(1 + r.nextInt(4)) { _ =>
        val id = next; next += 1
        PlanStage(id, (first until id).filter(_ => r.nextInt(3) == 0), r.nextInt(4), Vector.fill(1 + r.nextInt(9))(1 + r.nextInt(if (r.nextInt(5) == 0) 60 else 12)))
      }
      PlanJob(j, r.nextInt(20), stages)
    }
    Plan(jobs, r.nextInt(15))
  }

  private def execute(plan: Plan, slots: Int): (Long, Vector[String]) = {
    var now = 0L
    val jobs = new ArrayBuffer[J](); val stages = new ArrayBuffer[S](); val tasks = new ArrayBuffer[T]()
    for (job <- plan.jobs) {
      now += job.gap
      val from = now
      val submit = mutable.Map.empty[Int, Long]
      val done = mutable.Map.empty[Int, Long]
      val launched = mutable.Map.empty[Int, Int].withDefaultValue(0)
      val live = new ArrayBuffer[T]()
      while (done.size < job.stages.length) {
        for (s <- job.stages if !done.contains(s.id) && launched(s.id) == s.durations.length && !live.exists(t => t.stage == s.id && t.finish > now)) done(s.id) = now
        for (s <- job.stages if !submit.contains(s.id) && s.parents.forall(done.contains)) submit(s.id) = (from +: s.parents.map(done)).max + s.lag
        for (s <- job.stages; if submit.get(s.id).exists(_ <= now))
          while (launched(s.id) < s.durations.length && live.count(_.finish > now) < slots) {
            val p = launched(s.id)
            live += T(s.id, p, now, now + s.durations(p))
            launched(s.id) = p + 1
          }
        if (done.size < job.stages.length) now += 1
      }
      for (s <- job.stages) stages += S(s.id, s.durations.length, s.parents, submit(s.id), done(s.id))
      tasks ++= live
      jobs += J(job.id, job.stages.map(_.id), from, now)
    }
    (now + plan.tail, log(now + plan.tail, Seq(X(0, "1", slots)), jobs.toSeq, stages.toSeq, tasks.toSeq))
  }

  private def replayMatchesRealScheduler(): Unit =
    for (seed <- 1 to 300) {
      val r = new Random(seed)
      val plan = randomPlan(r)
      val slots = 2 * (1 + r.nextInt(3))
      val (wall, lines) = execute(plan, slots)
      val a = audit(lines)
      same(s"replay seed $seed", a.replay.wall, wall)
      for (s <- a.scales) same(s"replay seed $seed at ${s.slots} slots", s.wall, execute(plan, s.slots)._1)
      same(s"floor seed $seed", a.floor, execute(plan, 1000)._1)
    }

  /** Reclassifies each millisecond from the definitions, without edges or running counters. */
  private def partitionMatchesBruteForce(): Unit =
    for (seed <- 1 to 200) {
      val r = new Random(seed * 7919L)
      val end = 80 + r.nextInt(120)
      def span(limit: Int): (Long, Long) = { val a = r.nextInt(limit); (a.toLong, (a + 1 + r.nextInt(math.max(1, limit - a))).toLong) }
      val stages = Vector.tabulate(1 + r.nextInt(4)) { i => val (a, b) = span(end); S(i, 1 + r.nextInt(8), Nil, a, b) }
      val tasks = stages.flatMap(s => (0 until s.n).map { p => val a = s.from + r.nextInt((s.to - s.from).toInt); T(s.id, p, a, a + r.nextInt((s.to - a).toInt + 1)) })
      val jobs = stages.map(s => J(s.id, Seq(s.id), math.max(0, s.from - r.nextInt(3)), s.to + r.nextInt(4)))
      val execs = Vector.tabulate(1 + r.nextInt(3))(i => X(r.nextInt(end / 2), s"e$i", 1 + r.nextInt(5))) ++
        (if (r.nextBoolean()) Some(X(end * 3 / 4, "e0", 0)) else None)
      val a = audit(log(end + 5, execs, jobs, stages, tasks))
      val want = mutable.Map.empty[Bucket, Long].withDefaultValue(0L)
      val stop = (end + 5L) max (jobs.map(_.to).max min (end + 5L))
      for (t <- 0L until stop) {
        val busyTasks = tasks.filter(x => x.launch <= t && x.finish > t)
        val waiting = tasks.count { x => val s = stages(x.stage); s.from <= t && x.launch > t }
        val slots = execs.filter(x => x.cores > 0 && x.at <= t && !execs.exists(y => y.cores == 0 && y.id == x.id && y.at <= t)).map(_.cores).sum
        val open = jobs.exists(j => j.from <= t && j.to > t)
        val everHad = execs.exists(x => x.cores > 0 && x.at <= t)
        val b = busyTasks.length
        val bucket: Bucket =
          if (b > 0) {
            if (b >= slots || (waiting > 0 && b * 10 >= slots * 9)) Bucket.Saturated
            else if (waiting > 0) Bucket.Scheduling
            else if (busyTasks.map(_.stage).distinct.map(stages(_).n).sum < slots) Bucket.NarrowStage
            else Bucket.Tail
          } else if (open) { if (waiting == 0) Bucket.JobOverhead else if (slots == 0) Bucket.NoExecutors else Bucket.Scheduling }
          else if (!everHad && jobs.forall(_.from > t)) Bucket.Startup
          else Bucket.Driver
        want(bucket) += 1
      }
      for (b <- Bucket.all) same(s"partition seed $seed ${b.key}", a.clock.of(b), want(b))
      same(s"partition total seed $seed", a.clock.byBucket.values.sum, a.app.wall)
    }

  private def baselineAddsUp(): Unit =
    for (seed <- 1 to 50) {
      val r = new Random(seed)
      val a = audit(execute(randomPlan(r), 2)._2)
      val b = audit(execute(randomPlan(r), 3)._2)
      same(s"baseline seed $seed", Delta.between(a, b).map(_.change).sum, b.app.wall - a.app.wall)
      same(s"baseline to itself $seed", Delta.between(a, a), Vector.empty)
    }

  // ---- diagnosis

  /** One stage of 16 tasks on 8 slots, each 1s long, with partition 15 replaced. */
  private def oneBadTask(change: T => T): Audit = {
    val base = Vector.tabulate(16)(p => T(0, p, if (p < 8) 0 else 1000, if (p < 8) 1000 else 2000, bytes = 1000000))
    val tasks = base.init :+ change(base.last)
    val end = tasks.map(_.finish).max
    audit(log(end, Seq(X(0, "1", 8)), Seq(J(0, Seq(0), 0, end)), Seq(S(0, 16, Nil, 0, end)), tasks))
  }

  private def causes(): Unit = {
    def top(a: Audit) = a.findings.headOption.map(_.finding.kind).getOrElse("none")
    val slow = 11000L
    same("no finding on a balanced stage", top(oneBadTask(identity)), "none")
    val skew = oneBadTask(_.copy(finish = slow, bytes = 10000000))
    same("ten times the data", top(skew), "data-skew")
    // 15 normal units plus the hot one cut into 10 is 25 seconds of work, four rounds on eight slots.
    same("split work is conserved and spread", skew.findings.head.savedMs, 11000L - 4000L)
    same("gc", top(oneBadTask(_.copy(finish = slow, cpu = 1000, gc = 9000))), "gc-straggler")
    same("fetch", top(oneBadTask(_.copy(finish = slow, cpu = 1000, fetch = 9000))), "fetch-straggler")
    same("cpu", top(oneBadTask(_.copy(finish = slow))), "compute-skew")
    same("external wait", top(oneBadTask(_.copy(finish = slow, cpu = 1000))), "blocked-straggler")
    same("time before the body", top(oneBadTask(_.copy(finish = slow, run = 1000))), "slow-start")
    same("slightly more data does not explain ten times the run", top(oneBadTask(_.copy(finish = slow, bytes = 2100000))), "compute-skew")
    same("saving when the straggler behaves", oneBadTask(_.copy(finish = slow)).findings.head.savedMs, 9000L)

    val retried = Vector.tabulate(8)(p => T(0, p, 0, 1000)) ++ Vector(T(1, 0, 1000, 4000, ok = false), T(1, 0, 4000, 5000, attempt = 1)) ++
      Vector.tabulate(7)(p => T(1, p + 1, 1000, 2000))
    val r = audit(log(5000, Seq(X(0, "1", 8)), Seq(J(0, Seq(0, 1), 0, 5000)), Seq(S(0, 8, Nil, 0, 1000), S(1, 8, Seq(0), 1000, 5000)), retried))
    same("retry is one finding", r.findings.map(f => (f.finding.kind, f.savedMs)), Vector(("retries", 3000L)))
    same("retry waste", r.wastedMillis, 3000L)

    same("overlapping speculative copy counts once",
      SimModel.occupied(EventLog.load(write(log(900, Nil, Nil, Nil, Seq(T(0, 0, 0, 900, ok = false), T(0, 0, 500, 800, spec = true))))).stages(0).tasks.toSeq), 900L)

    val narrow = audit(log(8000, Seq(X(0, "1", 8)), Seq(J(0, Seq(0), 0, 8000)), Seq(S(0, 1, Nil, 0, 8000)), Seq(T(0, 0, 0, 8000))))
    same("one partition on eight slots", narrow.findings.map(f => (f.finding.kind, f.savedMs)), Vector(("too-few-partitions", 7000L)))
    same("narrow bucket", narrow.clock.of(Bucket.NarrowStage), 8000L)
    same("smaller cluster is just as good", narrow.rightSize(0.1).map(_.slots), Some(4))

    val tiny = Vector.tabulate(1000)(p => T(0, p, p / 4 * 20L, p / 4 * 20L + 20, run = 5))
    val t = audit(log(5000, Seq(X(0, "1", 4)), Seq(J(0, Seq(0), 0, 5000)), Seq(S(0, 1000, Nil, 0, 5000)), tiny))
    same("tiny tasks", top(t), "tiny-tasks")

    val hosts = Vector.tabulate(40) { p =>
      val bad = p % 4 == 3
      T(0, p, p / 4 * 1500L, p / 4 * 1500L + (if (bad) 1500 else 500), host = if (bad) "bad" else s"h${p % 4}")
    }
    val h = audit(log(15000, Seq(X(0, "1", 4)), Seq(J(0, Seq(0), 0, 15000)), Seq(S(0, 40, Nil, 0, 15000)), hosts))
    same("slow host is named", h.findings.find(_.finding.kind == "slow-host").map(_.finding.title), Some("bad"))
    check("slow host tasks are not also called stragglers", !h.findings.exists(_.finding.kind == "compute-skew"))

    // 200 iterations of the same skewed stage, each half a percent of the run.
    val rounds = 0 until 200
    val loop = audit(log(400000, Seq(X(0, "1", 4)), rounds.map(i => J(i, Seq(i), i * 2000L, i * 2000L + 2000)),
      rounds.map(i => S(i, 4, Nil, i * 2000L, i * 2000L + 2000, "loop")),
      rounds.flatMap(i => (0 until 4).map(p => T(i, p, i * 2000L, i * 2000L + (if (p == 0) 2000 else 500))))).map(_.replaceAll("\"loop\\d+\"", "\"loop\"")))
    same("a loop is one finding", loop.findings.map(f => (f.finding.kind, f.finding.stageIds.length, f.savedMs)), Vector(("compute-skew", 200, 300000L)))

    val gap = audit(log(9000, Seq(X(500, "1", 1)), Seq(J(0, Seq(0), 1000, 2000), J(1, Seq(1), 7000, 8000)),
      Seq(S(0, 1, Nil, 1000, 2000), S(1, 1, Nil, 7000, 8000)), Seq(T(0, 0, 1000, 2000), T(1, 0, 7000, 8000))))
    same("driver gaps", gap.findings.map(f => (f.finding.kind, f.savedMs)), Vector(("driver-gaps", 6000L)))
    same("startup", gap.clock.of(Bucket.Startup), 500L)
  }

  // ---- reading

  private def reading(): Unit = {
    val lines = execute(randomPlan(new Random(3)), 2)._2
    val want = audit(lines).app.wall
    val gz = work.resolve("log.gz")
    val out = new GZIPOutputStream(Files.newOutputStream(gz))
    out.write(lines.mkString("\n").getBytes(UTF_8)); out.close()
    same("gzip", EventLog.load(gz).wall, want)

    val cut = EventLog.load(write(lines.init :+ lines.last.take(20)))
    check("cut last line is a warning", cut.warnings.exists(_.contains("cut short")) && cut.warnings.exists(_.contains("no application end")))
    fails("bad line in the middle", "line 2")(EventLog.load(write(Vector(lines.head, """{"Event":"SparkListenerJobEnd",""") ++ lines.tail)))
    fails("not an event log", "line 1")(EventLog.load(write(Vector("hello"))))
    fails("json that is not Spark", "Event field")(EventLog.load(write(Vector("""{"a":1}""", """{"a":2}"""))))
    fails("empty file", "no Spark events")(EventLog.load(Files.write(work.resolve("empty"), Array.emptyByteArray)))
    fails("two applications", "more than one application")(EventLog.load(write(lines ++ lines.map(_.replace("app-1", "app-2")))))
    fails("lz4", "lz4")(EventLog.load(write(lines, "log.lz4")))
    fails("missing", "no such file")(EventLog.load(work.resolve("nope")))

    def rolled(name: String, parts: (String, Seq[String])*): Path = {
      val dir = Files.createDirectory(work.resolve(name))
      Files.write(dir.resolve("appstatus_app-1"), Array.emptyByteArray)
      parts.foreach { case (n, ls) => Files.write(dir.resolve(n), ls.mkString("", "\n", "\n").getBytes(UTF_8)) }
      dir
    }
    val (a, rest) = lines.splitAt(4)
    val (b, c) = rest.splitAt(5)
    val whole = EventLog.load(rolled("eventlog_v2_a", "events_10_app-1" -> c, "events_9_app-1" -> b, "events_8_app-1" -> a))
    same("rolled files sort by number", whole.wall, want)
    check("first rolled file missing", whole.warnings.exists(_.contains("events_8")))
    check("hole in rolled files", EventLog.load(rolled("eventlog_v2_b", "events_1_x" -> (a ++ b), "events_3_x" -> c)).warnings.exists(_.contains("missing after events_1")))
    val compact = EventLog.load(rolled("eventlog_v2_c", "events_1_x" -> Seq("garbage"), "events_2_x" -> Seq("garbage"), "events_2_x.compact" -> (a ++ b), "events_3_x" -> c))
    check("compaction replaces older files", compact.wall == want && compact.warnings.exists(_.contains("compacted")))
    fails("a directory of logs", "events_N")(EventLog.load(work))

    def json(s: String, skip: String*) = new JsonLine(s, skip.toSet).parse()
    same("json values", json("""{"a":[1,-2.5e1,true,null,"x\"@u00e9\n"],"b":{}}""".replace('@', '\\')), Map[String, Any]("a" -> Vector[Any](1L, -25.0, true, null, "x\"\u00e9\n"), "b" -> Map.empty))
    same("json skip", json("""{"a":{"q":["}\"]",{"r":1}]},"b":2,"a":[],"a":7,"a":"\\"}""", "a"), Map("b" -> 2L))
    for (bad <- Seq("{", """{"a"}""", """{"a":1,}""", "[1 2]", "\"\\x\"", "nul", "1 1", """{"a":}""", "\"abc", "[" * 5000)) fails(s"json ${bad.take(10)}", "column")(json(bad))
    for (bad <- Seq("""{"a":}""", """{"a":[}""", """{"a":"x""")) fails(s"json skip $bad", "column")(json(bad, "a"))

    val cores = lines.map(l => if (l.contains("LogStart")) l + "\n" + """{"Event":"SparkListenerResourceProfileAdded","Resource Profile Id":0,"Task Resource Requests":{"cpus":{"Resource Name":"cpus","Amount":2.0}}}""" else l)
    same("two cpus per task halve the slots", EventLog.load(write(cores)).peakSlots, 1)
    same("control characters are removed", Text.oneLine("a\u001b[31mb\nc"), "a [31mb c")
    same("call site path is shortened", Text.oneLine("count at /srv/jobs/etl.py:12"), "count at etl.py:12")
  }

  // ---- command line

  private def cli(): Unit = {
    def run(args: String*): (Int, String, String) = {
      val out = new StringBuilder; val err = new StringBuilder
      val code = SparkWallClockAuditor.run(args.toList, s => { out.append(s); () }, s => { err.append(s); () })
      (code, out.toString, err.toString)
    }
    val bad = Vector.tabulate(8)(p => T(0, p, 0, if (p == 7) 9000 else 1000))
    def one(tasks: Seq[T], end: Long) = log(end, Seq(X(0, "1", 8)), Seq(J(0, Seq(0), 0, end)), Seq(S(0, 8, Nil, 0, end)), tasks)
    val slow = write(one(bad, 9000)).toString
    val fast = write(one(bad.init :+ T(0, 7, 0, 1000), 1000)).toString
    val cut = write(one(bad, 9000).init).toString
    same("plain run", run(slow)._1, 0)
    same("saving gate fails", run("--max-saving", "20", slow)._1, 1)
    same("saving gate passes", run("--max-saving", "20%", fast)._1, 0)
    same("utilization gate", run("--min-utilization", "50", slow)._1, 1)
    same("regression gate", run("--max-regression", "10", "--baseline", fast, slow)._1, 1)
    same("regression gate other way", run("--max-regression", "10", "--baseline", slow, fast)._1, 0)
    for (gate <- Seq("--max-saving", "--min-utilization")) same(s"$gate cannot judge a cut log", run(gate, "20", cut)._1, 3)
    same("cut baseline", run("--max-regression", "900", "--baseline", cut, slow)._1, 3)
    for (args <- Seq(Seq(), Seq("--nope", slow), Seq("--top", "0", slow), Seq("--scale", "0,1", slow), Seq("--scale", "NaN", slow),
        Seq(slow, fast), Seq("--max-regression", "5", slow), Seq("--format", "xml", slow), Seq("--tolerance"), Seq(s"$slow.none")))
      same(s"bad usage $args", run(args: _*)._1, 2)
    check("help", run("--help")._2.startsWith("usage"))
    val (_, json, _) = run("--format", "json", "--baseline", fast, slow)
    val parsed = new Fields(new JsonLine(json, Set.empty).parse().asInstanceOf[Map[String, Any]])
    same("json wall", parsed.long("wallMs"), 9000L)
    same("json buckets add up", parsed.obj("buckets").raw.values.map(_.asInstanceOf[Long]).sum, 9000L)
    same("json baseline", parsed.obj("baseline").long("changeMs"), 8000L)
    same("no jobs at all", run(write(log(100, Nil, Nil, Nil, Nil)).toString)._1, 0)
  }

  def main(args: Array[String]): Unit = {
    replayMatchesRealScheduler()
    partitionMatchesBruteForce()
    baselineAddsUp()
    causes()
    reading()
    cli()
    val s = Files.walk(work)
    try s.sorted(java.util.Comparator.reverseOrder[Path]()).forEach(p => Files.delete(p)) finally s.close()
    println(s"${checks - failures} of $checks checks passed")
    if (failures > 0) System.exit(1)
  }
}
