/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.spark.sql.execution.benchmark

import java.io.File
import java.nio.charset.StandardCharsets
import java.nio.file.Files

import scala.collection.mutable

import org.apache.spark.benchmark.Benchmark
import org.apache.spark.internal.config.Python.PYTHON_WORKER_REUSE
import org.apache.spark.internal.config.UI.UI_ENABLED
import org.apache.spark.sql.{DataFrame, Encoders, SparkSession}
import org.apache.spark.sql.IntegratedUDFTestUtils.{createUserDefinedPythonDataSource, pandasVer, pyarrowVer, pythonVer, shouldTestPandasUDFs}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.GenericInternalRow
import org.apache.spark.sql.catalyst.plans.logical.PreparedExternalLookupJoin
import org.apache.spark.sql.classic
import org.apache.spark.sql.connector.ExternalLookupSelection
import org.apache.spark.sql.connector.catalog.{SupportsRead, Table, TableCapability, TableProvider}
import org.apache.spark.sql.connector.expressions.{NamedReference, Transform}
import org.apache.spark.sql.connector.expressions.filter.Predicate
import org.apache.spark.sql.connector.read.{ExternalLookup, ExternalLookupReader, ExternalLookupReaderFactory, ExternalLookupResultCursor, Scan, ScanBuilder, SupportsExternalLookup}
import org.apache.spark.sql.execution.SQLExecution
import org.apache.spark.sql.execution.joins.ExternalLookupJoinExec
import org.apache.spark.sql.execution.streaming.runtime.{MemoryStream, StreamingQueryWrapper}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.streaming.StreamingQuery
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.apache.spark.unsafe.types.UTF8String
import org.apache.spark.util.Utils

/**
 * Benchmark of streaming lookup joins with a Python data source, against the same workload on
 * a Scala connector.
 *
 * Both lookup sources serve `id BIGINT, k INT, payload STRING`: for each key, `matches` rows
 * `(key, k, "payload")` with `k` in [0, matches). They select the equality on `id`, and allow
 * `maxRows` parameter rows per request. The Python source returns its rows as `(ordinal, row)`
 * tuples, or, with `form=batch`, as one `pyarrow.RecordBatch` per request that it builds with
 * NumPy, as a connector would whose backend returns columnar data.
 *
 * The throughput cases join a stream of one partition with the lookup source and write to the
 * `noop` sink. Each timed iteration is one micro-batch of a running query; adding its rows to
 * the stream is not timed. After each case, the benchmark checks the lookup join's metrics of the
 * last micro-batch, and, for Python, the type of the values that `lookup` yielded.
 *
 * It needs Python with PySpark's dependencies, pandas and PyArrow, as `PYSPARK_PYTHON` or
 * `python3`, and `SPARK_HOME` set to the root of the Spark checkout. To run this benchmark:
 * {{{
 *   1. without sbt:
 *      bin/spark-submit --class <this class> --jars <spark core test jar> <spark sql test jar>
 *   2. build/sbt "sql/Test/runMain <this class>"
 *   3. generate result:
 *      SPARK_GENERATE_BENCHMARK_FILES=1 build/sbt "sql/Test/runMain <this class>"
 *      Results will be written to "benchmarks/PythonDataSourceLookupBenchmark-results.txt".
 * }}}
 * The arguments, if any, name the groups to run: requestSize, matches, cardinality, latency and
 * planning.
 */
object PythonDataSourceLookupBenchmark extends SqlBasedBenchmark {
  private val pythonSourceName = "benchmark_python_lookup"
  private val scalaSource = classOf[ScalaLookupBenchmarkSource].getName
  private val queryCount = new java.util.concurrent.atomic.AtomicInteger()

  private val pythonSourceScript =
    s"""
       |import os
       |from pyspark.sql.datasource import DataSource, DataSourceLookupReader, EqualTo
       |
       |PAYLOAD = "payload"
       |
       |class BenchmarkLookupReader(DataSourceLookupReader):
       |    def __init__(self, options):
       |        self.matches = int(options.get("matches", "1"))
       |        self.max_rows = int(options.get("maxRows", "1000"))
       |        self.form = options.get("form", "tuple")
       |        self.marker_dir = options.get("markerDir")
       |        self.marked = False
       |
       |    def selectLookupPredicates(self, candidates):
       |        # Records each planning call, on the driver.
       |        if self.marker_dir:
       |            with open(os.path.join(self.marker_dir, "plans"), "a") as f:
       |                f.write("plan\\n")
       |        return [i for i, c in enumerate(candidates)
       |                if isinstance(c, EqualTo) and c.attribute == ("id",)][:1]
       |
       |    def maxParameterRowsPerRequest(self):
       |        return self.max_rows
       |
       |    def mark(self, value):
       |        # Records, once per reader, the type of the first value that lookup() yields.
       |        if self.marker_dir and not self.marked:
       |            self.marked = True
       |            with open(os.path.join(self.marker_dir, f"form-{os.getpid()}"), "w") as f:
       |                f.write(type(value).__name__)
       |
       |    def lookup(self, parameters):
       |        m = self.matches
       |        if m == 0:
       |            return
       |        if self.form == "batch":
       |            import numpy as np
       |            import pyarrow as pa
       |
       |            n = len(parameters)
       |            keys = np.fromiter((p[0] for p in parameters), dtype=np.int64, count=n)
       |            batch = pa.RecordBatch.from_arrays(
       |                [
       |                    pa.array(np.repeat(np.arange(n, dtype=np.int32), m)),
       |                    pa.array(np.repeat(keys, m)),
       |                    pa.array(np.tile(np.arange(m, dtype=np.int32), n)),
       |                    pa.repeat(PAYLOAD, n * m),
       |                ],
       |                names=["ordinal", "id", "k", "payload"])
       |            self.mark(batch)
       |            yield batch
       |        else:
       |            rows = ((ordinal, (key, k, PAYLOAD))
       |                    for ordinal, (key,) in enumerate(parameters) for k in range(m))
       |            if not self.marked:
       |                first = next(rows)
       |                self.mark(first)
       |                yield first
       |            yield from rows
       |
       |class $pythonSourceName(DataSource):
       |    def schema(self):
       |        return "id BIGINT, k INT, payload STRING"
       |
       |    def lookupReader(self, schema):
       |        return BenchmarkLookupReader(self.options)
       |""".stripMargin

  // The configurations that affect the numbers, pinned to their defaults. A `def`: the session
  // is created before the fields of this object are initialized.
  private def pinnedConfs: Seq[(String, String)] = Seq(
    PYTHON_WORKER_REUSE.key -> "true",
    SQLConf.ARROW_EXECUTION_MAX_RECORDS_PER_BATCH.key -> "10000",
    SQLConf.JOIN_EXTERNAL_LOOKUP_CACHE_ENABLED.key -> "true",
    SQLConf.JOIN_EXTERNAL_LOOKUP_MAX_BATCH_BYTES.key -> "64m",
    SQLConf.PYTHON_FILTER_PUSHDOWN_ENABLED.key -> "false",
    SQLConf.PYTHON_LIMIT_PUSHDOWN_ENABLED.key -> "false")

  override def getSparkSession: SparkSession = {
    val builder = SparkSession.builder()
      .master("local[1]")
      .appName(this.getClass.getCanonicalName)
      .config(SQLConf.SHUFFLE_PARTITIONS.key, 1)
      .config(UI_ENABLED.key, false)
    pinnedConfs.foreach { case (key, value) => builder.config(key, value) }
    builder.getOrCreate()
  }

  private def session: classic.SparkSession = spark.asInstanceOf[classic.SparkSession]

  /** A lookup source of the benchmark. */
  private case class Source(name: String, format: String, options: Map[String, String]) {
    def isPython: Boolean = format == pythonSourceName
  }

  private def sources(matches: Int, maxRows: Int): Seq[Source] = {
    val options = Map("matches" -> matches.toString, "maxRows" -> maxRows.toString)
    Seq(
      Source("Scala connector", scalaSource, options),
      Source("Python, tuples", pythonSourceName, options + ("form" -> "tuple")),
      Source("Python, RecordBatches", pythonSourceName, options + ("form" -> "batch")))
  }

  /** A running query that joins a stream of keys with a lookup source. */
  private class LookupQuery(source: Source, markerDir: File) {
    val input: MemoryStream[Long] = MemoryStream[Long](1)(Encoders.scalaLong, session.sqlContext)
    private val stream = input.toDF()
    private val lookup: DataFrame = spark.read.format(source.format)
      .options(source.options + ("markerDir" -> markerDir.getAbsolutePath)).load()
    val query: StreamingQuery = stream.join(lookup, stream("value") === lookup("id"))
      .writeStream.format("noop")
      .queryName(s"python_lookup_benchmark_${queryCount.incrementAndGet()}")
      .start()

    /** Runs one micro-batch of the keys; only the micro-batch is timed. */
    def runBatch(keys: Seq[Long], timer: Benchmark.Timer): Unit = {
      input.addData(keys)
      timer.startTiming()
      query.processAllAvailable()
      timer.stopTiming()
    }

    /** The metrics of the lookup join in the last micro-batch. */
    def joinMetrics: Map[String, Long] = {
      val execution = query.asInstanceOf[StreamingQueryWrapper].streamingQuery.lastExecution
      val join = execution.executedPlan.collectFirst { case j: ExternalLookupJoinExec => j }.get
      Seq("numInputRows", "numLookupRequests", "numLookupParameterRows", "numCacheHits",
        "numOutputRows").map(key => key -> join.metrics(key).value).toMap
    }

    /** The number of times that Python planned the lookup of this query. */
    def pythonPlans: Int = {
      val file = new File(markerDir, "plans")
      if (!file.exists()) 0 else Files.readAllLines(file.toPath).size()
    }

    /** The types of the first values that the Python readers yielded. */
    def pythonForms: Set[String] = Option(markerDir.listFiles()).toSeq.flatten
      .filter(_.getName.startsWith("form-"))
      .map(f => new String(Files.readAllBytes(f.toPath), StandardCharsets.UTF_8)).toSet
  }

  private def report(line: String): Unit = {
    // scalastyle:off println
    println(line)
    // scalastyle:on println
    output.foreach(_.write((line + "\n").getBytes(StandardCharsets.UTF_8)))
  }

  /**
   * Runs one throughput benchmark: each case joins micro-batches of `numRows` stream rows, with
   * the keys `keys(i)`, with its source, and `check` validates the join metrics of the case.
   */
  private def throughput(
      title: String,
      numRows: Int,
      cases: Seq[Source],
      keys: Int => Long,
      check: (Source, Map[String, Long]) => Unit): Unit = {
    val batch = (0 until numRows).map(keys)
    val benchmark = new Benchmark(title, numRows, minNumIters = 3, output = output)
    val queries = mutable.LinkedHashMap.empty[Source, LookupQuery]
    val markerDirs = cases.map(c => c -> Utils.createTempDir()).toMap
    cases.foreach { source =>
      benchmark.addTimerCase(source.name) { timer =>
        queries.getOrElseUpdate(source, new LookupQuery(source, markerDirs(source)))
          .runBatch(batch, timer)
      }
    }
    try {
      benchmark.run()
      queries.foreach { case (source, query) =>
        val metrics = query.joinMetrics
        val forms = if (source.isPython) query.pythonForms else Set.empty[String]
        report(s"  check ${source.name}: " +
          metrics.toSeq.sortBy(_._1).map { case (k, v) => s"$k=$v" }.mkString(", ") +
          (if (source.isPython) s", lookup yielded ${forms.mkString("/")}" else ""))
        assert(metrics("numInputRows") == numRows, s"$title, ${source.name}: $metrics")
        if (source.isPython && metrics("numOutputRows") > 0) {
          val expected = if (source.options("form") == "batch") "RecordBatch" else "tuple"
          assert(forms == Set(expected), s"$title, ${source.name}: yielded $forms")
        }
        check(source, metrics)
      }
      report("")
    } finally {
      queries.values.foreach(_.query.stop())
      markerDirs.values.foreach(Utils.deleteRecursively)
    }
  }

  /** Distinct keys: every stream row needs a request, and no row is served from the cache. */
  private def checkDistinctKeys(numRows: Int, maxRows: Int, matches: Int)(
      source: Source, metrics: Map[String, Long]): Unit = {
    val expected = Map(
      "numLookupRequests" -> (numRows + maxRows - 1).toLong / maxRows,
      "numLookupParameterRows" -> numRows.toLong,
      "numCacheHits" -> 0L,
      "numOutputRows" -> numRows.toLong * matches)
    expected.foreach { case (key, value) =>
      assert(metrics(key) == value, s"${source.name}: $key = ${metrics(key)}, not $value")
    }
  }

  private def requestSizeBenchmark(): Unit = {
    Seq(1, 10, 100, 1000).foreach { maxRows =>
      val numRows = maxRows match {
        case 1 => 5000
        case 10 => 20000
        case _ => 100000
      }
      throughput(
        s"maxParameterRowsPerRequest = $maxRows, 1 match per key, distinct keys",
        numRows, sources(matches = 1, maxRows), _.toLong,
        checkDistinctKeys(numRows, maxRows, matches = 1))
    }
  }

  private def matchesBenchmark(): Unit = {
    val numRows = 100000
    Seq(0, 1, 10).foreach { matches =>
      throughput(
        s"$matches matches per key, 1000 parameter rows per request, distinct keys",
        numRows, sources(matches, maxRows = 1000), _.toLong,
        checkDistinctKeys(numRows, 1000, matches))
    }
  }

  private def cardinalityBenchmark(): Unit = {
    val numRows = 100000
    Seq(numRows, numRows / 10, 100).foreach { numKeys =>
      throughput(
        s"$numKeys distinct keys in $numRows rows, 1 match per key, 1000 parameter rows " +
          "per request",
        numRows, sources(matches = 1, maxRows = 1000), i => (i % numKeys).toLong,
        (source, metrics) => {
          // The join reads the stream in batches of 1000 rows, the request size, and groups the
          // rows of a batch by key. Each key is looked up once in a micro-batch, and the cache
          // serves every later group of the key: one cache hit per group, whatever its rows.
          val groups = (numRows / 1000).toLong * math.min(1000, numKeys)
          assert(metrics("numLookupParameterRows") == numKeys, s"${source.name}: $metrics")
          assert(metrics("numCacheHits") == groups - numKeys, s"${source.name}: $metrics")
          assert(metrics("numOutputRows") == numRows, s"${source.name}: $metrics")
        })
    }
  }

  /**
   * The latency of one-row requests, the requests of real-time mode by default: in one task,
   * the reader of the planned lookup serves `numRequests` requests of one new key each, after
   * `warmup` requests, and each request is timed from `lookupBatch` until its cursor is closed.
   */
  private def requestLatencyBenchmark(): Unit = {
    val warmup = 2000
    val numRequests = 20000
    report(s"Latency of one-row requests ($numRequests requests after $warmup, 1 match per " +
      "key), in microseconds:")
    report("%-30s %10s %10s %10s %10s".format("Source", "p50", "p90", "p99", "mean"))
    report("-" * 74)
    sources(matches = 1, maxRows = 1).foreach { source =>
      val lookup = spark.read.format(source.format).options(source.options).load()
      val stream = MemoryStream[Long](1)(Encoders.scalaLong, session.sqlContext).toDF()
      // The reader factory of the planned lookup, from a plan of the join that does not run.
      val factory = withSQLConf(SQLConf.UNSUPPORTED_OPERATION_CHECK_ENABLED.key -> "false") {
        stream.join(lookup, stream("value") === lookup("id"))
          .queryExecution.optimizedPlan.collectFirst {
            case join: PreparedExternalLookupJoin => join.readerFactory
          }.get
      }
      val latencies = SQLExecution.withSQLConfPropagated(session) {
        session.sparkContext.parallelize(Seq(0), 1)
          .mapPartitions(_ => Iterator(PythonDataSourceLookupBenchmarkTasks
            .requestLatencies(factory, warmup, numRequests)))
          .collect().head
      }.sorted
      def micros(nanos: Double): String = "%10.1f".format(nanos / 1000)
      def percentile(p: Double): Double =
        latencies(math.min(latencies.length - 1, (p * latencies.length).toInt)).toDouble
      report("%-30s %s %s %s %s".format(source.name, micros(percentile(0.5)),
        micros(percentile(0.9)), micros(percentile(0.99)),
        micros(latencies.sum.toDouble / latencies.length)))
    }
    report("")
  }

  /**
   * The time of a micro-batch of one row, and the planning time that the query reports for it.
   * Spark reuses the Python lookup plan of a query while filter and limit pushdown are off, and
   * plans the lookup in Python again in every micro-batch when one of them is on.
   */
  private def planningBenchmark(): Unit = {
    val numBatches = 20
    val cases = Seq(
      "Scala connector" -> (scalaSource, "false"),
      "Python, pushdown off (reused)" -> (pythonSourceName, "false"),
      "Python, pushdown on (planned)" -> (pythonSourceName, "true"))
    val benchmark = new Benchmark(
      "Micro-batch of one row, by planning mode", 1, minNumIters = numBatches, output = output)
    val queries = mutable.LinkedHashMap.empty[String, LookupQuery]
    val planningTimes = mutable.Map.empty[String, Seq[Long]]
    val batches = mutable.Map.empty[String, Long]
    cases.foreach { case (name, (format, pushdown)) =>
      val source = Source(name, format, Map("matches" -> "1", "maxRows" -> "1000"))
      benchmark.addTimerCase(name, numBatches) { timer =>
        withSQLConf(SQLConf.PYTHON_FILTER_PUSHDOWN_ENABLED.key -> pushdown) {
          val query = queries.getOrElseUpdate(name, new LookupQuery(source, Utils.createTempDir()))
          query.runBatch(Seq(timer.iteration.toLong + 1), timer)
          if (timer.iteration == numBatches - 1) {
            planningTimes(name) = query.query.recentProgress.toSeq.takeRight(numBatches)
              .map(_.durationMs.get("queryPlanning").longValue())
            batches(name) = query.query.lastProgress.batchId + 1
          }
        }
      }
    }
    try {
      benchmark.run()
      report(s"Planning time of the last $numBatches micro-batches (queryPlanning), in ms:")
      report("%-40s %8s %8s %8s %14s".format("Case", "median", "min", "max", "Python plans"))
      report("-" * 83)
      cases.foreach { case (name, (format, _)) =>
        val times = planningTimes(name).sorted
        val plans = if (format == pythonSourceName) queries(name).pythonPlans.toString else "-"
        report("%-40s %8d %8d %8d %14s".format(
          name, times(times.length / 2), times.head, times.last, plans))
      }
      report(s"(The queries ran up to ${batches.values.max} micro-batches each, warm-up included.)")
      // With pushdown off, Python plans the lookup once per query, when it starts, and Spark
      // reuses the plan. With pushdown on, Python plans it again in every micro-batch.
      val reused = queries("Python, pushdown off (reused)").pythonPlans
      val planned = queries("Python, pushdown on (planned)").pythonPlans
      assert(reused <= 2, s"Python planned the lookup $reused times with pushdown off")
      assert(planned >= batches("Python, pushdown on (planned)"),
        s"Python planned the lookup $planned times with pushdown on")
      report("")
    } finally {
      queries.values.foreach(_.query.stop())
    }
  }

  override def runBenchmarkSuite(mainArgs: Array[String]): Unit = {
    require(shouldTestPandasUDFs,
      "This benchmark needs Python with PySpark, pandas and PyArrow (PYSPARK_PYTHON or python3).")
    report(s"Python $pythonVer, pandas $pandasVer, PyArrow $pyarrowVer")
    report(s"Configurations: ${pinnedConfs.map { case (k, v) => s"$k=$v" }.mkString(", ")}")
    report("")
    session.dataSource.registerPython(pythonSourceName,
      createUserDefinedPythonDataSource(pythonSourceName, pythonSourceScript))
    // The arguments, if any, name the groups to run.
    val groups = Seq(
      ("requestSize", "Throughput by request size", () => requestSizeBenchmark()),
      ("matches", "Throughput by matches per key", () => matchesBenchmark()),
      ("cardinality", "Throughput by key cardinality (lookup cache hits)",
        () => cardinalityBenchmark()),
      ("latency", "Latency of one-row requests", () => requestLatencyBenchmark()),
      ("planning", "Driver planning time per micro-batch", () => planningBenchmark()))
    val unknown = mainArgs.toSet -- groups.map(_._1)
    require(unknown.isEmpty, s"Unknown groups ${unknown.mkString(", ")}; the groups are " +
      groups.map(_._1).mkString(", "))
    groups.filter(g => mainArgs.isEmpty || mainArgs.contains(g._1)).foreach {
      case (_, title, run) => runBenchmark(title)(run())
    }
  }
}

/** The code of the benchmark that runs in tasks, outside the benchmark object. */
object PythonDataSourceLookupBenchmarkTasks {
  def requestLatencies(
      factory: ExternalLookupReaderFactory,
      warmup: Int,
      numRequests: Int): Array[Long] = {
    val reader = factory.createReader()
    try {
      val latencies = new Array[Long](numRequests)
      var i = 0
      while (i < warmup + numRequests) {
        val parameters = Array[InternalRow](new GenericInternalRow(Array[Any](i.toLong)))
        val start = System.nanoTime()
        val cursor = reader.lookupBatch(parameters)
        try {
          while (cursor.next()) {
            cursor.get()
          }
        } finally {
          cursor.close()
        }
        val elapsed = System.nanoTime() - start
        if (i >= warmup) latencies(i - warmup) = elapsed
        i += 1
      }
      latencies
    } finally {
      reader.close()
    }
  }
}

/**
 * A Scala lookup-only source that serves the workload of the Python benchmark source: for each
 * key, `matches` rows `(key, k, "payload")`, and `maxRows` parameter rows per request.
 */
class ScalaLookupBenchmarkSource extends TableProvider {
  override def inferSchema(options: CaseInsensitiveStringMap): StructType =
    ScalaLookupBenchmarkTable.schema

  override def getTable(
      schema: StructType,
      partitioning: Array[Transform],
      properties: java.util.Map[String, String]): Table = {
    val options = new CaseInsensitiveStringMap(properties)
    ScalaLookupBenchmarkTable(options.getInt("matches", 1), options.getInt("maxRows", 1000))
  }
}

case class ScalaLookupBenchmarkTable(matches: Int, maxRows: Int) extends Table with SupportsRead {
  override def name(): String = "ScalaLookupBenchmarkTable"
  override def schema(): StructType = ScalaLookupBenchmarkTable.schema
  override def capabilities(): java.util.Set[TableCapability] =
    java.util.EnumSet.of(TableCapability.EXTERNAL_LOOKUP)

  override def newScanBuilder(options: CaseInsensitiveStringMap): ScanBuilder =
    new SupportsExternalLookup {
      override def selectLookupPredicates(candidates: Array[Predicate]): Array[Int] =
        ExternalLookupSelection.positionsWhere(candidates) { candidate =>
          candidate.name() == "=" && (candidate.children()(0) match {
            case reference: NamedReference => reference.fieldNames().sameElements(Array("id"))
            case _ => false
          })
        }.take(1)

      override def build(): Scan = new Scan {
        override def readSchema(): StructType = schema()
        override def toExternalLookup(): ExternalLookup = new ExternalLookup {
          override def maxParameterRowsPerRequest(): Int = maxRows
          override def createReaderFactory(): ExternalLookupReaderFactory =
            ScalaLookupBenchmarkReaderFactory(matches)
        }
      }
    }
}

object ScalaLookupBenchmarkTable {
  val schema: StructType = new StructType()
    .add("id", "bigint").add("k", "int").add("payload", "string")
}

case class ScalaLookupBenchmarkReaderFactory(matches: Int) extends ExternalLookupReaderFactory {
  override def createReader(): ExternalLookupReader = new ExternalLookupReader {
    private val payload = UTF8String.fromString("payload")

    override def lookupBatch(parameters: Array[InternalRow]): ExternalLookupResultCursor =
      new ExternalLookupResultCursor {
        // One row object for all results: Spark copies each row before it calls next() again.
        private val row = new GenericInternalRow(Array[Any](null, null, payload))
        private var ordinal = 0
        private var k = -1

        override def next(): Boolean = {
          if (matches == 0) return false
          k += 1
          if (k == matches) {
            k = 0
            ordinal += 1
          }
          if (ordinal >= parameters.length) return false
          row.setLong(0, parameters(ordinal).getLong(0))
          row.setInt(1, k)
          true
        }

        override def inputOrdinal(): Int = ordinal
        override def get(): InternalRow = row
        override def close(): Unit = {}
      }

    override def close(): Unit = {}
  }
}
