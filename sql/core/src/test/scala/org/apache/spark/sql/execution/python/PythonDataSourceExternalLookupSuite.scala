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

package org.apache.spark.sql.execution.python

import scala.jdk.CollectionConverters._

import org.apache.spark.sql.{AnalysisException, DataFrame, Encoders, Row}
import org.apache.spark.sql.IntegratedUDFTestUtils.{createUserDefinedPythonDataSource, shouldTestPandasUDFs}
import org.apache.spark.sql.catalyst.plans.logical.PreparedExternalLookupJoin
import org.apache.spark.sql.connector.catalog.{SupportsRead, Table}
import org.apache.spark.sql.connector.catalog.TableCapability._
import org.apache.spark.sql.connector.expressions.FieldReference
import org.apache.spark.sql.connector.expressions.filter.Predicate
import org.apache.spark.sql.connector.read.{LookupParameter, SupportsPushDownRequiredColumns}
import org.apache.spark.sql.execution.datasources.v2.{BatchScanExec, DataSourceV2Relation, ExternalLookupRelation}
import org.apache.spark.sql.execution.datasources.v2.python.{PythonExternalLookupReaderFactory, PythonScan, PythonScanBuilder}
import org.apache.spark.sql.execution.metric.SQLMetrics
import org.apache.spark.sql.execution.streaming.runtime.MemoryStream
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{IntegerType, LongType, StructType}

/**
 * Tests of the driver-side planning of external lookups on Python data sources. The lookup
 * reader selects its lookup predicates with the Python expression of the `select` option, over
 * the list `candidates`, and returns the Python literal of the `maxRows` option, when given, from
 * `maxParameterRowsPerRequest()`.
 */
class PythonDataSourceExternalLookupSuite extends PythonDataSourceSuiteBase {
  private val quotedName = s"`$dataSourceName`"

  // The methods of a batch reader of a data source that serves batch reads and lookups.
  private val batchReaderMethods =
    """
      |    def partitions(self):
      |        return [InputPartition(0)]
      |
      |    def read(self, partition):
      |        yield (1, 0, "one")
      |""".stripMargin

  /**
   * A data source with the schema `id BIGINT, tier INT, name STRING` that serves lookups, and
   * batch reads when `batchReader` holds the methods of its batch reader.
   */
  private def lookupSourceScript(
      batchReader: Option[String] = Some(batchReaderMethods),
      lookupReaderMethods: String = ""): String = {
    val reader = batchReader.map { methods =>
      s"""
         |class TestReader(DataSourceReader):
         |$methods
         |""".stripMargin
    }.getOrElse("")
    val readerMethod = if (batchReader.isDefined) {
      """
        |    def reader(self, schema):
        |        return TestReader()
        |""".stripMargin
    } else {
      ""
    }
    s"""
       |import ast
       |from pyspark.sql.datasource import (
       |    DataSource,
       |    DataSourceLookupReader,
       |    DataSourceReader,
       |    EqualTo,
       |    InputPartition,
       |    LookupParameter,
       |)
       |from pyspark.sql.types import LongType
       |$reader
       |class TestLookupReader(DataSourceLookupReader):
       |    def __init__(self, options):
       |        self.options = options
       |$lookupReaderMethods
       |    def selectLookupPredicates(self, candidates):
       |        select = self.options.get(
       |            "select", "[c for c in candidates if c.attribute == ('id',)][:1]")
       |        return eval(select, {
       |            "candidates": candidates,
       |            "EqualTo": EqualTo,
       |            "LookupParameter": LookupParameter,
       |            "LongType": LongType,
       |        })
       |
       |    def maxParameterRowsPerRequest(self):
       |        if "maxRows" in self.options:
       |            return ast.literal_eval(self.options["maxRows"])
       |        return super().maxParameterRowsPerRequest()
       |
       |    def lookup(self, parameters):
       |        return iter([])
       |
       |class $dataSourceName(DataSource):
       |    def schema(self):
       |        return "id BIGINT, tier INT, name STRING"
       |$readerMethod
       |    def lookupReader(self, schema):
       |        return TestLookupReader(self.options)
       |""".stripMargin
  }

  private def registerLookupSource(script: String): Unit = {
    spark.dataSource.registerPython(
      dataSourceName, createUserDefinedPythonDataSource(dataSourceName, script))
  }

  // The tests plan streaming queries without running them, so the check that a streaming query
  // is run with `writeStream.start()` is turned off.
  private def withExternalLookup(confs: (String, String)*)(f: => Unit): Unit = {
    withSQLConf(Seq(
      SQLConf.PYTHON_EXTERNAL_LOOKUP_ENABLED.key -> "true",
      SQLConf.UNSUPPORTED_OPERATION_CHECK_ENABLED.key -> "false") ++ confs: _*)(f)
  }

  private def lookupTable(options: (String, String)*): DataFrame =
    spark.read.format(dataSourceName).options(options.toMap).load()

  /** A streaming DataFrame of the column `value BIGINT`, joined with `lookup` on its `id`. */
  private def joinWithStream(lookup: DataFrame): DataFrame = {
    val stream = MemoryStream[Long](1)(Encoders.scalaLong, spark.sqlContext).toDF()
    stream.join(lookup, stream("value") === lookup("id"))
  }

  private def preparedLookupJoin(df: DataFrame): Option[PreparedExternalLookupJoin] =
    df.queryExecution.optimizedPlan.collectFirst {
      case join: PreparedExternalLookupJoin => join
    }

  private def lookupRelation(df: DataFrame): DataSourceV2Relation =
    df.queryExecution.analyzed.collectFirst {
      case relation: DataSourceV2Relation => relation
      case lookup: ExternalLookupRelation => lookup.relation
    }.get

  private def table(df: DataFrame): Table = lookupRelation(df).table

  private def scanBuilder(df: DataFrame): PythonScanBuilder = {
    val relation = lookupRelation(df)
    relation.table.asInstanceOf[SupportsRead].newScanBuilder(relation.options)
      .asInstanceOf[PythonScanBuilder]
  }

  private def candidate(name: String, column: String, parameter: LookupParameter): Predicate =
    new Predicate(name, Array(FieldReference.column(column), parameter))

  test("a lookup-only Python data source is read by lookups without a hint") {
    assume(shouldTestPandasUDFs)
    registerLookupSource(lookupSourceScript(batchReader = None))
    withExternalLookup() {
      val lookup = lookupTable()
      assert(lookup.queryExecution.analyzed.isInstanceOf[ExternalLookupRelation])
      assert(table(lookup).capabilities().asScala ===
        Set(EXTERNAL_LOOKUP, BATCH_WRITE, MICRO_BATCH_READ, STREAMING_WRITE, TRUNCATE))

      val joined = joinWithStream(lookup)
      val prepared = preparedLookupJoin(joined).get
      assert(prepared.scan.isInstanceOf[PythonScan])
      assert(prepared.readerFactory.isInstanceOf[PythonExternalLookupReaderFactory])
      // The default of maxParameterRowsPerRequest() is Spark's own cap.
      assert(prepared.maxParameterRowsPerRequest === 1000)

      // A batch read of a lookup-only data source fails.
      checkError(
        exception = intercept[AnalysisException] { lookup.queryExecution.optimizedPlan },
        condition = "UNSUPPORTED_FEATURE.TABLE_OPERATION",
        parameters = Map("tableName" -> quotedName, "operation" -> "batch scan"))
    }
  }

  test("a Python data source that serves batch reads and lookups needs the hint") {
    assume(shouldTestPandasUDFs)
    registerLookupSource(lookupSourceScript())
    withExternalLookup() {
      val lookup = lookupTable()
      assert(table(lookup).capabilities().asScala === Set(
        BATCH_READ, EXTERNAL_LOOKUP, BATCH_WRITE, MICRO_BATCH_READ, STREAMING_WRITE, TRUNCATE))
      assert(preparedLookupJoin(joinWithStream(lookup)).isEmpty)
      assert(preparedLookupJoin(joinWithStream(lookup.hint("EXTERNAL_LOOKUP"))).isDefined)
      checkAnswer(lookup, Row(1L, 0, "one"))
    }
  }

  test("Python data sources keep their capabilities when external lookups are disabled") {
    assume(shouldTestPandasUDFs)
    registerLookupSource(lookupSourceScript(batchReader = None))
    withSQLConf(
        SQLConf.PYTHON_EXTERNAL_LOOKUP_ENABLED.key -> "false",
        SQLConf.UNSUPPORTED_OPERATION_CHECK_ENABLED.key -> "false") {
      val lookup = lookupTable()
      assert(lookup.queryExecution.analyzed.isInstanceOf[DataSourceV2Relation])
      assert(table(lookup).capabilities().asScala ===
        Set(BATCH_READ, BATCH_WRITE, MICRO_BATCH_READ, STREAMING_WRITE, TRUNCATE))
      assert(preparedLookupJoin(joinWithStream(lookup)).isEmpty)
    }
  }

  test("batch reads of a Python data source that also serves lookups keep their pushdown") {
    assume(shouldTestPandasUDFs)
    registerLookupSource(lookupSourceScript(batchReader = Some(
      """
        |    def pushFilters(self, filters):
        |        for f in filters:
        |            if f != EqualTo(("tier",), 0):
        |                yield f
        |
        |    def pushLimit(self, limit):
        |        return True
        |""".stripMargin + batchReaderMethods)))
    withExternalLookup(
        SQLConf.PYTHON_FILTER_PUSHDOWN_ENABLED.key -> "true",
        SQLConf.PYTHON_LIMIT_PUSHDOWN_ENABLED.key -> "true") {
      def scanMetadata(df: DataFrame): Map[String, String] =
        collectFirst(df.queryExecution.executedPlan) {
          case scan: BatchScanExec => scan.scan.asInstanceOf[PythonScan].getMetaData()
        }.get

      val filtered = lookupTable().filter("tier = 0")
      assert(scanMetadata(filtered)("PushedFilters") === "[EqualTo(tier,0)]")
      checkAnswer(filtered, Row(1L, 0, "one"))
      val limited = lookupTable().limit(1)
      assert(scanMetadata(limited)("PushedLimit") === "LIMIT 1")
      checkAnswer(limited, Row(1L, 0, "one"))
    }
  }

  test("the lookup reader's selection keeps the offered instances and its order") {
    assume(shouldTestPandasUDFs)
    registerLookupSource(lookupSourceScript(batchReader = None))
    withExternalLookup() {
      // Two candidates of the same shape, as from `t.id = s.a AND t.id = s.b`, are distinct.
      val firstId = candidate("=", "id", new LookupParameter(LongType))
      val tier = candidate(">=", "tier", new LookupParameter(IntegerType))
      val secondId = candidate("=", "id", new LookupParameter(LongType))
      val candidates = Array(firstId, tier, secondId)

      val builder = scanBuilder(lookupTable("select" -> "[candidates[2], candidates[1]]"))
      val selected = builder.selectLookupPredicates(candidates)
      assert(selected.length === 2)
      assert(selected(0) eq secondId)
      assert(selected(1) eq tier)

      val lookup = builder.build().toExternalLookup()
      assert(lookup.maxParameterRowsPerRequest() === 1000)
      val factory = lookup.createReaderFactory().asInstanceOf[PythonExternalLookupReaderFactory]
      // The parameter row has one field per selected predicate, in the order of the selection.
      assert(factory.parameterTypes === Seq(LongType, IntegerType))
      assert(factory.arrowForm === false)

      // Every offered shape is passed on to Python and back.
      val shapes = Seq("=", "<=>", "<", "<=", ">", ">=").map { name =>
        candidate(name, "id", new LookupParameter(LongType))
      }.toArray
      val reversed = scanBuilder(lookupTable("select" -> "candidates[::-1]"))
        .selectLookupPredicates(shapes)
      assert(reversed.toSeq.zip(shapes.reverse).forall { case (a, b) => a eq b })
    }
  }

  test("an invalid selection of lookup predicates fails the query") {
    assume(shouldTestPandasUDFs)
    registerLookupSource(lookupSourceScript(batchReader = None))
    withExternalLookup() {
      def planningError(select: String): AnalysisException = intercept[AnalysisException] {
        joinWithStream(lookupTable("select" -> select)).queryExecution.optimizedPlan
      }

      checkError(
        exception = planningError("[]"),
        condition = "EXTERNAL_LOOKUP_JOIN_UNSUPPORTED.NO_LOOKUP_PREDICATE",
        parameters = Map("table" -> quotedName))
      checkError(
        exception = planningError("[candidates[0], candidates[0]]"),
        condition = "DATA_SOURCE_INVALID_EXTERNAL_LOOKUP.DUPLICATE_SELECTED_PREDICATE",
        parameters = Map("table" -> quotedName, "predicate" -> "id = ?"))
      checkError(
        exception = planningError("[EqualTo(('id',), LookupParameter(LongType()))]"),
        condition = "PYTHON_DATA_SOURCE_ERROR",
        parameters = Map(
          "action" -> "plan",
          "type" -> "lookup",
          "msg" -> "(?s).*DATA_SOURCE_EXTRANEOUS_LOOKUP_PREDICATES.*"),
        matchPVals = true)
      checkError(
        exception = planningError("candidates[0]"),
        condition = "PYTHON_DATA_SOURCE_ERROR",
        parameters = Map(
          "action" -> "plan",
          "type" -> "lookup",
          "msg" -> "(?s).*DATA_SOURCE_INVALID_RETURN_TYPE.*selectLookupPredicates.*"),
        matchPVals = true)
    }
  }

  test("maxParameterRowsPerRequest must return a positive int") {
    assume(shouldTestPandasUDFs)
    registerLookupSource(lookupSourceScript(batchReader = None))
    withExternalLookup() {
      def planned(maxRows: String): DataFrame =
        joinWithStream(lookupTable("maxRows" -> maxRows))

      assert(preparedLookupJoin(planned("5")).get.maxParameterRowsPerRequest === 5)
      Seq("0", "-1").foreach { maxRows =>
        checkError(
          exception = intercept[AnalysisException] {
            planned(maxRows).queryExecution.optimizedPlan
          },
          condition = "DATA_SOURCE_INVALID_EXTERNAL_LOOKUP.NON_POSITIVE_MAX_PARAMETER_ROWS",
          parameters = Map("table" -> quotedName, "value" -> maxRows))
      }
      Seq("True", "'5'").foreach { maxRows =>
        checkError(
          exception = intercept[AnalysisException] {
            planned(maxRows).queryExecution.optimizedPlan
          },
          condition = "PYTHON_DATA_SOURCE_ERROR",
          parameters = Map(
            "action" -> "plan",
            "type" -> "lookup",
            "msg" -> "(?s).*DATA_SOURCE_INVALID_RETURN_TYPE.*maxParameterRowsPerRequest.*"),
          matchPVals = true)
      }
    }
  }

  test("filters on the lookup side are pushed into the lookup reader") {
    assume(shouldTestPandasUDFs)
    // The batch reader pushes no filter, and the lookup reader pushes `tier = 2`, so the scan
    // reports the filters that the lookup reader pushes.
    registerLookupSource(lookupSourceScript(
      batchReader = Some(
        """
          |    def pushFilters(self, filters):
          |        return filters
          |""".stripMargin + batchReaderMethods),
      lookupReaderMethods =
        """
          |    def pushFilters(self, filters):
          |        for f in filters:
          |            if f != EqualTo(("tier",), 2):
          |                yield f
          |""".stripMargin))
    withExternalLookup(SQLConf.PYTHON_FILTER_PUSHDOWN_ENABLED.key -> "true") {
      val lookup = lookupTable().hint("EXTERNAL_LOOKUP").filter("tier = 2")
      val prepared = preparedLookupJoin(joinWithStream(lookup)).get
      assert(prepared.scan.asInstanceOf[PythonScan].getMetaData()("PushedFilters") ===
        "[EqualTo(tier,2)]")
    }
    // A lookup reader that implements pushFilters() fails while filter pushdown is disabled.
    withExternalLookup(SQLConf.PYTHON_FILTER_PUSHDOWN_ENABLED.key -> "false") {
      checkError(
        exception = intercept[AnalysisException] {
          joinWithStream(lookupTable().hint("EXTERNAL_LOOKUP")).queryExecution.optimizedPlan
        },
        condition = "PYTHON_DATA_SOURCE_ERROR",
        parameters = Map(
          "action" -> "plan",
          "type" -> "lookup",
          "msg" -> "(?s).*DATA_SOURCE_PUSHDOWN_DISABLED.*TestLookupReader.*pushFilters.*"),
        matchPVals = true)
    }
  }

  // The methods of a lookup reader that prunes the columns to the Python expression of the
  // `prune` option, over the required schema `required`, by default the required schema itself.
  private val pruningLookupReaderMethods =
    """
      |    def pruneColumns(self, requiredSchema):
      |        from pyspark.sql.types import IntegerType, StructField, StructType
      |        return eval(self.options.get("prune", "required"), {
      |            "required": requiredSchema,
      |            "IntegerType": IntegerType,
      |            "StructField": StructField,
      |            "StructType": StructType,
      |        })
      |""".stripMargin

  test("a lookup reader that prunes columns reads only the required columns") {
    assume(shouldTestPandasUDFs)
    registerLookupSource(lookupSourceScript(
      batchReader = None, lookupReaderMethods = pruningLookupReaderMethods))
    withExternalLookup() {
      val lookup = lookupTable()
      val joined = joinWithStream(lookup).select("value", "name")
      val prepared = preparedLookupJoin(joined).get
      // Spark keeps `id`, which the selected predicate `id = ?` reads, and drops `tier`.
      val pruned = StructType.fromDDL("id BIGINT, name STRING")
      assert(prepared.scan.readSchema() === pruned)
      assert(prepared.scan.asInstanceOf[PythonScan].getMetaData()("ReadSchema") ===
        pruned.simpleString)
      assert(prepared.lookupInput.map(_.name) === Seq("id", "name"))
      assert(prepared.lookupOutput.map(_.name) === Seq("name"))
      assert(prepared.readerFactory.asInstanceOf[PythonExternalLookupReaderFactory].readSchema ===
        pruned)

      // A read schema may hold more columns than Spark requires.
      val wider = preparedLookupJoin(joinWithStream(lookupTable(
        "prune" -> "StructType(required.fields + [StructField('tier', IntegerType())])"))
        .select("value", "name")).get
      assert(wider.scan.readSchema().fieldNames.toSeq === Seq("id", "name", "tier"))
    }

    // A lookup reader that does not override pruneColumns reads the whole table.
    registerLookupSource(lookupSourceScript(batchReader = None))
    withExternalLookup() {
      val prepared = preparedLookupJoin(joinWithStream(lookupTable()).select("value", "name")).get
      assert(prepared.scan.readSchema() === StructType.fromDDL("id BIGINT, tier INT, name STRING"))
    }
  }

  test("a pruned schema that breaks the rules of a read schema fails the query") {
    assume(shouldTestPandasUDFs)
    registerLookupSource(lookupSourceScript(
      batchReader = None, lookupReaderMethods = pruningLookupReaderMethods))
    withExternalLookup() {
      def planningError(prune: String): AnalysisException = intercept[AnalysisException] {
        joinWithStream(lookupTable("prune" -> prune)).select("value", "name")
          .queryExecution.optimizedPlan
      }

      checkError(
        exception = planningError("StructType([f for f in required.fields if f.name != 'name'])"),
        condition = "DATA_SOURCE_INVALID_EXTERNAL_LOOKUP.MISSING_SCAN_FIELD",
        parameters = Map("table" -> quotedName, "field" -> "`name`"))
      checkError(
        exception = planningError("StructType().add('id', 'integer').add('name', 'string')"),
        condition = "DATA_SOURCE_INVALID_EXTERNAL_LOOKUP.UNKNOWN_SCAN_FIELD",
        parameters = Map("table" -> quotedName, "field" -> "`id`"))
      checkError(
        exception = planningError("'id BIGINT, name STRING'"),
        condition = "PYTHON_DATA_SOURCE_ERROR",
        parameters = Map(
          "action" -> "plan",
          "type" -> "lookup",
          "msg" -> "(?s).*DATA_SOURCE_INVALID_RETURN_TYPE.*pruneColumns.*"),
        matchPVals = true)
    }
  }

  test("only lookup scans are pruned") {
    assume(shouldTestPandasUDFs)
    registerLookupSource(lookupSourceScript(lookupReaderMethods = pruningLookupReaderMethods))
    withExternalLookup() {
      // A batch read of a data source that also serves lookups is not pruned.
      val names = lookupTable().select("name")
      val batchScan = collectFirst(names.queryExecution.executedPlan) {
        case scan: BatchScanExec => scan.scan
      }.get
      assert(batchScan.readSchema() === StructType.fromDDL("id BIGINT, tier INT, name STRING"))
      checkAnswer(names, Row("one"))
      assert(scanBuilder(lookupTable()).isInstanceOf[SupportsPushDownRequiredColumns])
    }
    // The scan builder of a table without lookups prunes no columns, as before.
    withSQLConf(SQLConf.PYTHON_EXTERNAL_LOOKUP_ENABLED.key -> "false") {
      assert(!scanBuilder(lookupTable()).isInstanceOf[SupportsPushDownRequiredColumns])
    }
  }

  test("a lookup scan has the description and the custom metrics of its lookup reader") {
    assume(shouldTestPandasUDFs)
    registerLookupSource(lookupSourceScript(lookupReaderMethods =
      """
        |    def description(self):
        |        return self.options.get("description", super().description())
        |
        |    def supportedCustomMetrics(self):
        |        return ast.literal_eval(self.options.get("metrics", "{}"))
        |""".stripMargin))
    withExternalLookup() {
      def lookupScan(options: (String, String)*): PythonScan =
        preparedLookupJoin(joinWithStream(lookupTable(options: _*).hint("EXTERNAL_LOOKUP")))
          .get.scan.asInstanceOf[PythonScan]
      val pythonMetrics = PythonSQLMetrics.pythonSizeMetricsDesc

      // By default, the description is the class name, and there are no custom metrics.
      val default = lookupScan()
      assert(default.description() === "TestLookupReader")
      assert(default.supportedCustomMetrics().map(_.name()).toSet === pythonMetrics.keySet)

      val scan = lookupScan(
        "description" -> "MyStore(table=t)",
        "metrics" -> "{'backendCalls': 'number of backend calls'}")
      assert(scan.description() === "MyStore(table=t)")
      val metrics = scan.supportedCustomMetrics()
      assert(metrics.map(m => m.name() -> m.description()).toMap ===
        pythonMetrics + ("backendCalls" -> "number of backend calls"))
      // Spark creates the SQL metric of each custom metric, and sums the values of the tasks.
      val backendCalls = metrics.find(_.name() == "backendCalls").get
      SQLMetrics.createV2CustomMetric(spark.sparkContext, backendCalls)
      assert(backendCalls.aggregateTaskMetrics(Array(1L, 2L)) === "3")

      // A batch scan of the same data source keeps the description of a Python scan.
      val batchScan = collectFirst(lookupTable().queryExecution.executedPlan) {
        case scan: BatchScanExec => scan.scan
      }.get
      assert(batchScan.description() === "(Python)")

      // A custom metric may not take the name of a metric of every Python data source scan.
      checkError(
        exception = intercept[AnalysisException] {
          lookupScan("metrics" -> "{'pythonDataSent': 'bytes'}")
        },
        condition = "PYTHON_DATA_SOURCE_ERROR",
        parameters = Map(
          "action" -> "plan",
          "type" -> "lookup",
          "msg" -> "(?s).*supportedCustomMetrics\\(\\) returned the metric 'pythonDataSent'.*"),
        matchPVals = true)
    }
  }
}
