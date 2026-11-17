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

package org.apache.spark.sql.execution.datasources.v2.python

import java.io.{DataInputStream, DataOutputStream}

import scala.collection.mutable.ArrayBuffer
import scala.jdk.CollectionConverters._

import com.fasterxml.jackson.annotation.{JsonIgnore, JsonInclude}
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.scala.DefaultScalaModule
import net.razorvine.pickle.Pickler

import org.apache.spark.SparkException
import org.apache.spark.api.python._
import org.apache.spark.sql.catalyst.CatalystTypeConverters
import org.apache.spark.sql.catalyst.expressions.PythonUDF
import org.apache.spark.sql.catalyst.expressions.variant.VariantExpressionEvalUtils
import org.apache.spark.sql.catalyst.parser.CatalystSqlParser
import org.apache.spark.sql.catalyst.types.DataTypeUtils.toAttributes
import org.apache.spark.sql.catalyst.util.CaseInsensitiveMap
import org.apache.spark.sql.connector.expressions.NamedReference
import org.apache.spark.sql.connector.expressions.filter.{Predicate => V2Predicate}
import org.apache.spark.sql.connector.metric.{CustomMetric, CustomTaskMetric}
import org.apache.spark.sql.connector.read.LookupParameter
import org.apache.spark.sql.connector.write._
import org.apache.spark.sql.errors.QueryCompilationErrors
import org.apache.spark.sql.execution.metric.SQLMetric
import org.apache.spark.sql.execution.python.{ArrowPythonRunner, MapInBatchEvaluatorFactory, PythonPlannerRunner, PythonSQLMetrics}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.sources
import org.apache.spark.sql.sources.Filter
import org.apache.spark.sql.types.{ArrayType, BinaryType, DataType, StructField, StructType}
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.apache.spark.unsafe.types.VariantVal
import org.apache.spark.util.ArrayImplicits._

/**
 * A user-defined Python data source. This is used by the Python API.
 * Defines the interation between Python and JVM.
 *
 * @param dataSourceCls The Python data source class.
 */
case class UserDefinedPythonDataSource(dataSourceCls: PythonFunction) {

  /**
   * (Driver-side) Run Python process, and get the pickled Python Data Source
   * instance and its schema.
   */
  def createDataSourceInPython(
      shortName: String,
      options: CaseInsensitiveStringMap,
      userSpecifiedSchema: Option[StructType]): PythonDataSourceCreationResult = {
    new UserDefinedPythonDataSourceRunner(
      dataSourceCls,
      shortName,
      userSpecifiedSchema,
      CaseInsensitiveMap(options.asCaseSensitiveMap().asScala.toMap)).runInPython()
  }

  /**
   * (Driver-side) Run Python process to push down filters, get the updated
   * data source instance and the filter pushdown result.
   */
  def pushdownFiltersInPython(
      pythonResult: PythonDataSourceCreationResult,
      outputSchema: StructType,
      filters: Array[Filter]): Option[PythonFilterPushdownResult] = {
    val runner = new UserDefinedPythonDataSourceFilterPushdownRunner(
      createPythonFunction(pythonResult.dataSource),
      outputSchema,
      filters,
      limit = None,
      // Defer planning while limit pushdown is enabled: a later limit pass, or build(), plans
      // once it is known whether a limit is pushed. Plan here only when limit pushdown is off.
      planReadInfo = !SQLConf.get.pythonLimitPushDown
    )
    if (runner.isAnyFilterSupported) {
      Some(runner.runInPython())
    } else {
      None
    }
  }

  /**
   * (Driver-side) Run Python process to plan the read while optionally pushing down a limit, and
   * return a [[PythonFilterPushdownResult]] carrying which filters were pushed, whether the limit
   * was pushed, and the planned read info. The worker plans the read function and partitions in
   * this pass, except when a pushed `limit` is rejected: the reader may have mutated itself while
   * rejecting it, so the result's `readInfo` is then `None` and the caller plans the filters-only
   * read from a fresh reader instead.
   *
   * `limit` is the limit to push, or `None` to plan the read from the filters only -- the
   * build-time path uses `None` when the filter-pushdown pass deferred planning and no limit was
   * ultimately pushed.
   *
   * `filters` must be the filters that were previously pushed via [[pushdownFiltersInPython]] --
   * empty for a limit-only scan, where no filter pushdown ran -- so that replaying them brings
   * the reader to the same state it had during filter pushdown before `pushLimit` is called.
   */
  def pushdownLimitInPython(
      pythonResult: PythonDataSourceCreationResult,
      outputSchema: StructType,
      filters: Array[Filter],
      limit: Option[Int]): PythonFilterPushdownResult = {
    new UserDefinedPythonDataSourceFilterPushdownRunner(
      createPythonFunction(pythonResult.dataSource),
      outputSchema,
      filters,
      limit = limit,
      planReadInfo = true
    ).runInPython()
  }

  /**
   * (Driver-side) Run Python process to plan a lookup: create the lookup reader, push the
   * `filters` down to it and select the lookup predicates among the `candidates`, in the order in
   * which Spark calls a Scala connector. When the reader does not prune columns, this also
   * finishes planning, as [[finishLookupPlanInPython]] does; otherwise the selection carries the
   * reader for it.
   *
   * `filters` are the filters that [[PythonScanBuilder.pushFilters]] received, empty when filter
   * pushdown is disabled. `candidates` are the predicates that Spark offers to
   * [[org.apache.spark.sql.connector.read.SupportsExternalLookup.selectLookupPredicates]].
   */
  def planLookupInPython(
      pythonResult: PythonDataSourceCreationResult,
      schema: StructType,
      filters: Array[Filter],
      candidates: Array[V2Predicate]): PythonDataSourceLookupSelection = {
    new UserDefinedPythonDataSourceLookupPlanRunner(
      createPythonFunction(pythonResult.dataSource),
      schema,
      filters.toImmutableArraySeq,
      candidates.toImmutableArraySeq).runInPython()
  }

  /**
   * (Driver-side) Run Python process to finish planning the lookup of a reader that prunes
   * columns, from the reader that [[planLookupInPython]] returned: prune the columns to
   * `requiredSchema`, when Spark pruned them, then get the description, the custom metrics and
   * the maximum number of parameter rows per request.
   */
  def finishLookupPlanInPython(
      selection: PythonDataSourceLookupSelection,
      requiredSchema: Option[StructType]): PythonDataSourceLookupPlan = {
    new UserDefinedPythonDataSourceLookupFinishRunner(
      createPythonFunction(selection.reader),
      selection.parameterTypes,
      requiredSchema).runInPython()
  }

  /**
   * (Driver-side) Run Python process, and get the partition read functions, and
   * partition information.
   */
  def createReadInfoInPython(
      pythonResult: PythonDataSourceCreationResult,
      outputSchema: StructType,
      isStreaming: Boolean): PythonDataSourceReadInfo = {
    new UserDefinedPythonDataSourceReadRunner(
      createPythonFunction(pythonResult.dataSource),
      UserDefinedPythonDataSource.readInputSchema,
      outputSchema,
      isStreaming).runInPython()
  }

  /**
   * (Driver-side) Run Python process and get pickled write function.
   */
  def createWriteInfoInPython(
      provider: String,
      inputSchema: StructType,
      options: CaseInsensitiveStringMap,
      overwrite: Boolean,
      isStreaming: Boolean): PythonDataSourceWriteInfo = {
    new UserDefinedPythonDataSourceWriteRunner(
      dataSourceCls,
      provider,
      inputSchema,
      options.asCaseSensitiveMap().asScala.toMap,
      overwrite,
      isStreaming).runInPython()
  }

  /**
   * (Driver-side) Run Python process to either commit or abort a write operation.
   */
  def commitWriteInPython(
      writer: Array[Byte],
      messages: Array[WriterCommitMessage],
      abort: Boolean = false): Unit = {
    new UserDefinedPythonDataSourceCommitRunner(
      dataSourceCls, writer, messages, abort).runInPython()
  }

  /**
   * (Executor-side) Create an iterator that execute the Python function.
   */
  def createMapInBatchEvaluatorFactory(
      pickledFunc: Array[Byte],
      funcName: String,
      inputSchema: StructType,
      outputSchema: StructType,
      metrics: Map[String, SQLMetric],
      jobArtifactUUID: Option[String],
      sessionUUID: Option[String]): MapInBatchEvaluatorFactory = {
    val pythonFunc = createPythonFunction(pickledFunc)

    val pythonEvalType = PythonEvalType.SQL_MAP_ARROW_ITER_UDF

    val pythonUDF = PythonUDF(
      name = funcName,
      func = pythonFunc,
      dataType = outputSchema,
      children = toAttributes(inputSchema),
      evalType = pythonEvalType,
      udfDeterministic = false)

    val conf = SQLConf.get

    val pythonRunnerConf = ArrowPythonRunner.getPythonRunnerConfMap(conf)
    new MapInBatchEvaluatorFactory(
      toAttributes(outputSchema),
      Seq((ChainedPythonFunctions(Seq(pythonUDF.func)), pythonUDF.resultId.id)),
      inputSchema,
      outputSchema,
      conf.arrowMaxRecordsPerBatch,
      pythonEvalType,
      conf.sessionLocalTimeZone,
      conf.arrowUseLargeVarTypes,
      pythonRunnerConf,
      metrics,
      jobArtifactUUID,
      sessionUUID)
  }

  def createPythonMetrics(): Array[CustomMetric] = {
    // Do not add other metrics such as number of rows,
    // that is already included via DSv2.
    PythonSQLMetrics.pythonSizeMetricsDesc
      .map { case (k, v) => new PythonCustomMetric(k, v)}.toArray
  }

  def createPythonTaskMetrics(taskMetrics: Map[String, Long]): Array[CustomTaskMetric] = {
    taskMetrics.map { case (k, v) => new PythonCustomTaskMetric(k, v)}.toArray
  }

  def createPythonFunction(pickledFunc: Array[Byte]): PythonFunction = {
    SimplePythonFunction(
      command = pickledFunc.toImmutableArraySeq,
      envVars = dataSourceCls.envVars,
      pythonIncludes = dataSourceCls.pythonIncludes,
      pythonExec = dataSourceCls.pythonExec,
      pythonVer = dataSourceCls.pythonVer,
      broadcastVars = dataSourceCls.broadcastVars,
      accumulator = dataSourceCls.accumulator)
  }
}

object UserDefinedPythonDataSource {
  /**
   * The schema of the input to the Python data source read function.
   */
  val readInputSchema: StructType = new StructType().add("partition", BinaryType)

  /**
   * The schema of the output to the Python data source write function.
   */
  val writeOutputSchema: StructType = new StructType().add("message", BinaryType)

  /**
   * (Driver-side) Look up all available Python Data Sources.
   */
  def lookupAllDataSourcesInPython(): PythonLookupAllDataSourcesResult = {
    new UserDefinedPythonDataSourceLookupRunner(
      PythonUtils.createPythonFunction(Array.empty[Byte])).runInPython()
  }
}

/**
 * All Data Sources in Python
 */
case class PythonLookupAllDataSourcesResult(
    names: Array[String], dataSources: Array[Array[Byte]])

/**
 * A runner used to look up Python Data Sources available in Python path.
 */
private class UserDefinedPythonDataSourceLookupRunner(lookupSources: PythonFunction)
    extends PythonPlannerRunner[PythonLookupAllDataSourcesResult](lookupSources) {

  override val workerModule = "pyspark.sql.worker.lookup_data_sources"

  override protected def runnerConf: Map[String, String] = {
    super.runnerConf ++ SQLConf.get.pythonDataSourceProfiler.map(p =>
      Map(SQLConf.PYTHON_DATA_SOURCE_PROFILER.key -> p)
    ).getOrElse(Map.empty)
  }

  override protected def writeToPython(dataOut: DataOutputStream, pickler: Pickler): Unit = {
    // No input needed.
  }

  override protected def receiveFromPython(
      dataIn: DataInputStream): PythonLookupAllDataSourcesResult = {
    // Receive the pickled data source or an exception raised in Python worker.
    val length = dataIn.readInt()
    if (length == SpecialLengths.PYTHON_EXCEPTION_THROWN) {
      val msg = PythonWorkerUtils.readUTF(dataIn)
      throw QueryCompilationErrors.pythonDataSourceError(
        action = "lookup", tpe = "instance", msg = msg)
    }

    val shortNames = ArrayBuffer.empty[String]
    val pickledDataSources = ArrayBuffer.empty[Array[Byte]]
    val numDataSources = length

    for (_ <- 0 until numDataSources) {
      val shortName = PythonWorkerUtils.readUTF(dataIn)
      val pickledDataSource: Array[Byte] = PythonWorkerUtils.readBytes(dataIn)
      shortNames.append(shortName)
      pickledDataSources.append(pickledDataSource)
    }

    PythonLookupAllDataSourcesResult(
      names = shortNames.toArray,
      dataSources = pickledDataSources.toArray)
  }
}

/**
 * Used to store the result of creating a Python data source in the Python process.
 *
 * @param supportsLookup Whether the data source class implements `lookupReader()`.
 * @param supportsBatchRead Whether the data source class implements `reader()`.
 */
case class PythonDataSourceCreationResult(
    dataSource: Array[Byte],
    schema: StructType,
    supportsLookup: Boolean,
    supportsBatchRead: Boolean)

/**
 * A runner used to create a Python data source in a Python process and return the result.
 */
private class UserDefinedPythonDataSourceRunner(
    dataSourceCls: PythonFunction,
    provider: String,
    userSpecifiedSchema: Option[StructType],
    options: CaseInsensitiveMap[String])
  extends PythonPlannerRunner[PythonDataSourceCreationResult](dataSourceCls) {

  override val workerModule = "pyspark.sql.worker.create_data_source"

  override protected def runnerConf: Map[String, String] = {
    super.runnerConf ++ SQLConf.get.pythonDataSourceProfiler.map(p =>
      Map(SQLConf.PYTHON_DATA_SOURCE_PROFILER.key -> p)
    ).getOrElse(Map.empty)
  }

  override protected def writeToPython(dataOut: DataOutputStream, pickler: Pickler): Unit = {
    // Send python data source
    PythonWorkerUtils.writePythonFunction(dataSourceCls, dataOut)

    // Send the provider name
    PythonWorkerUtils.writeUTF(provider, dataOut)

    // Send the user-specified schema, if provided
    dataOut.writeBoolean(userSpecifiedSchema.isDefined)
    userSpecifiedSchema.map(_.json).foreach(PythonWorkerUtils.writeUTF(_, dataOut))

    // Send the options
    dataOut.writeInt(options.size)
    options.iterator.foreach { case (key, value) =>
      PythonWorkerUtils.writeUTF(key, dataOut)
      PythonWorkerUtils.writeUTF(value, dataOut)
    }
  }

  override protected def receiveFromPython(
      dataIn: DataInputStream): PythonDataSourceCreationResult = {
    // Receive the pickled data source or an exception raised in Python worker.
    val length = dataIn.readInt()
    if (length == SpecialLengths.PYTHON_EXCEPTION_THROWN) {
      val msg = PythonWorkerUtils.readUTF(dataIn)
      throw QueryCompilationErrors.pythonDataSourceError(
        action = "create", tpe = "instance", msg = msg)
    }

    // Receive the pickled data source.
    val pickledDataSourceInstance: Array[Byte] = PythonWorkerUtils.readBytes(length, dataIn)

    // Receive the schema.
    val isDDLString = dataIn.readInt()
    val schemaStr = PythonWorkerUtils.readUTF(dataIn)
    val schema = if (isDDLString == 1) {
      DataType.fromDDL(schemaStr)
    } else {
      DataType.fromJson(schemaStr)
    }
    if (!schema.isInstanceOf[StructType]) {
      throw QueryCompilationErrors.schemaIsNotStructTypeError(schemaStr, schema)
    }

    // Receive which of lookups and batch reads the data source class implements.
    val supportsLookup = dataIn.readInt() != 0
    val supportsBatchRead = dataIn.readInt() != 0

    PythonDataSourceCreationResult(
      dataSource = pickledDataSourceInstance,
      schema = schema.asInstanceOf[StructType],
      supportsLookup = supportsLookup,
      supportsBatchRead = supportsBatchRead)
  }
}

/**
 * @param readInfo The read function and partitions, when the worker planned them. Empty in two
 *                 cases: the filter-pushdown pass deferred planning (limit pushdown enabled), or a
 *                 pushed limit was rejected (the rejecting reader may be mutated). Planning then
 *                 happens on a later limit pass or at build time, from a fresh reader.
 * @param isFilterPushed A sequence of bools indicating whether each filter is pushed down.
 * @param isLimitPushed Whether the limit is pushed down. False when no limit was sent, and also
 *                      when a limit was sent but the reader rejected it.
 */
case class PythonFilterPushdownResult(
    readInfo: Option[PythonDataSourceReadInfo],
    isFilterPushed: collection.Seq[Boolean],
    isLimitPushed: Boolean = false
)

/**
 * Push down filters and optionally a limit to a Python data source.
 *
 * @param dataSource
 *   a Python data source instance
 * @param schema
 *   output schema of the Python data source
 * @param filters
 *   all filters to be pushed down
 * @param limit
 *   the limit to be pushed down, if any
 */
private class UserDefinedPythonDataSourceFilterPushdownRunner(
    dataSource: PythonFunction,
    schema: StructType,
    filters: collection.Seq[Filter],
    limit: Option[Int],
    // Whether the worker should plan (and send back) the read function and partitions in this
    // pass. Kept separate from `limit` so a build-time, filter-only planning pass can request
    // planning without a limit -- deriving it from `limit.isDefined` would force such a pass to
    // smuggle a dummy limit value in just to trigger planning.
    planReadInfo: Boolean)
    extends PythonPlannerRunner[PythonFilterPushdownResult](dataSource) {

  private val serializedFilters = new PythonDataSourceFilters(schema, filters)

  // See the logic in `pyspark.sql.worker.data_source_pushdown_filters.py`.
  override val workerModule = "pyspark.sql.worker.data_source_pushdown_filters"

  override protected def runnerConf: Map[String, String] = {
    super.runnerConf ++ SQLConf.get.pythonDataSourceProfiler.map(p =>
      Map(SQLConf.PYTHON_DATA_SOURCE_PROFILER.key -> p)
    ).getOrElse(Map.empty)
  }

  def isAnyFilterSupported: Boolean = serializedFilters.nonEmpty

  override protected def writeToPython(dataOut: DataOutputStream, pickler: Pickler): Unit = {
    // Send Python data source
    PythonWorkerUtils.writePythonFunction(dataSource, dataOut)

    // Send output schema
    PythonWorkerUtils.writeUTF(schema.json, dataOut)

    // Send the filters
    PythonWorkerUtils.writeUTF(serializedFilters.toJson, dataOut)

    // Send the limit, if any. -1 means no limit is pushed down.
    dataOut.writeInt(limit.getOrElse(-1))

    // Send configurations
    dataOut.writeInt(SQLConf.get.arrowMaxRecordsPerBatch)
    dataOut.writeBoolean(SQLConf.get.pythonFilterPushDown)
    dataOut.writeBoolean(SQLConf.get.pythonLimitPushDown)
    dataOut.writeBoolean(SQLConf.get.pysparkBinaryAsBytes)
    // Whether the worker should plan the read function and partitions. The filter-pushdown pass
    // sets this false while limit pushdown is enabled, because a later limit pass -- or
    // build-time planning -- will plan once it is known whether a limit is pushed, so
    // `partitions()`/`read()` never run on a reader whose plan would be discarded.
    dataOut.writeBoolean(planReadInfo)
  }

  override protected def receiveFromPython(dataIn: DataInputStream): PythonFilterPushdownResult = {
    // Whether a read function + partitions follow. Read first so that an exception raised in the
    // worker (sent as PYTHON_EXCEPTION_THROWN) is surfaced here instead of being misread as data.
    val hasReadInfo = dataIn.readInt()
    if (hasReadInfo == SpecialLengths.PYTHON_EXCEPTION_THROWN) {
      val msg = PythonWorkerUtils.readUTF(dataIn)
      throw QueryCompilationErrors.pythonDataSourceError(
        action = "plan",
        tpe = "read",
        msg = msg
      )
    }
    // Receive the read function and partitions, when the worker planned them. None follow when the
    // filter-pushdown pass defers planning (limit pushdown enabled) or when a pushed limit was
    // rejected; build() (or a later limit pass) then plans them from a fresh reader instead.
    val readInfo = if (hasReadInfo != 0) {
      Some(PythonDataSourceReadInfo.receive(dataIn))
    } else {
      None
    }

    // Receive the pushed filters as a list of indices.
    val numFiltersPushed = dataIn.readInt()
    val isFilterPushed = ArrayBuffer.fill(filters.length)(false)
    for (_ <- 0 until numFiltersPushed) {
      val i = dataIn.readInt()
      isFilterPushed(serializedFilters.filterIndex(i)) = true
    }

    // Receive whether the limit was pushed down, sent as 1 or 0.
    val isLimitPushed = dataIn.readInt() != 0

    PythonFilterPushdownResult(
      readInfo = readInfo,
      isFilterPushed = isFilterPushed,
      isLimitPushed = isLimitPushed
    )
  }
}

/**
 * The filters that a Python planning worker receives, serialized to the JSON that
 * `pyspark.sql.worker.data_source_pushdown_filters.read_filters` reads. A filter that Python does
 * not support is left out, so the worker reports a filter by its position among the serialized
 * ones, which [[filterIndex]] maps back to its position in `filters`.
 *
 * @param schema the schema of the Python data source, which the filters reference
 * @param filters the filters to send
 */
private[python] class PythonDataSourceFilters(
    schema: StructType,
    filters: collection.Seq[Filter]) {

  private case class SerializedFilter(
      name: String,
      columnPath: collection.Seq[String],
      @JsonInclude(JsonInclude.Include.NON_ABSENT)
      value: Option[VariantVal],
      @JsonInclude(JsonInclude.Include.NON_DEFAULT)
      isNegated: Boolean,
      @JsonIgnore
      index: Int
  )

  private val mapper = new ObjectMapper().registerModules(DefaultScalaModule)

  private def getField(attribute: String): (Seq[String], StructField) = {
    val columnPath = CatalystSqlParser.parseMultipartIdentifier(attribute)
    val (_, field) = schema
      .findNestedField(columnPath, includeCollections = true)
      .getOrElse(
        throw QueryCompilationErrors.pythonDataSourceError(
          action = "plan",
          tpe = "filter",
          msg = s"Cannot find field $columnPath in schema"
        )
      )
    (columnPath, field)
  }

  private val serialized = filters.zipWithIndex.flatMap {
    case (filter, i) =>
      // Unwrap Not filter
      val (childFilter, isNegated) = filter match {
        case sources.Not(f) => (f, true)
        case _ => (filter, false)
      }

      def construct(
          name: String,
          attribute: String,
          value: Option[Any],
          mapDataType: DataType => DataType = identity): Option[SerializedFilter] = {
        val (columnPath, field) = getField(attribute)
        val dataType = mapDataType(field.dataType)
        val variant = for (v <- value) yield {
          val catalystValue = CatalystTypeConverters.convertToCatalyst(v)
          try {
            VariantExpressionEvalUtils.castToVariant(catalystValue, dataType)
          } catch {
            case _: MatchError =>
              // filter is unsupported if we can't cast it to variant
              return None
          }
        }
        Some(SerializedFilter(name, columnPath, variant, isNegated, i))
      }

      childFilter match {
        case sources.EqualTo(attribute, value) =>
          construct("EqualTo", attribute, Some(value))
        case sources.EqualNullSafe(attribute, value) =>
          construct("EqualNullSafe", attribute, Some(value))
        case sources.GreaterThan(attribute, value) =>
          construct("GreaterThan", attribute, Some(value))
        case sources.GreaterThanOrEqual(attribute, value) =>
          construct("GreaterThanOrEqual", attribute, Some(value))
        case sources.LessThan(attribute, value) =>
          construct("LessThan", attribute, Some(value))
        case sources.LessThanOrEqual(attribute, value) =>
          construct("LessThanOrEqual", attribute, Some(value))
        case sources.In(attribute, value) =>
          construct("In", attribute, Some(value), ArrayType(_))
        case sources.IsNull(attribute) =>
          construct("IsNull", attribute, None)
        case sources.IsNotNull(attribute) =>
          construct("IsNotNull", attribute, None)
        case sources.StringStartsWith(attribute, value) =>
          construct("StringStartsWith", attribute, Some(value))
        case sources.StringEndsWith(attribute, value) =>
          construct("StringEndsWith", attribute, Some(value))
        case sources.StringContains(attribute, value) =>
          construct("StringContains", attribute, Some(value))
        // collation aware filters are currently not supported
        // And, Or are currently not supported
        case _ =>
          None
      }
  }

  def nonEmpty: Boolean = serialized.nonEmpty

  def toJson: String = mapper.writeValueAsString(serialized)

  /** The position in `filters` of the `i`-th serialized filter. */
  def filterIndex(i: Int): Int = serialized(i).index
}

/**
 * The result of the first pass of lookup planning in Python, with
 * [[UserDefinedPythonDataSourceLookupPlanRunner]].
 *
 * @param reader The lookup reader after the selection, pickled: the planned reader when `plan` is
 *               defined, and the reader that [[UserDefinedPythonDataSourceLookupFinishRunner]]
 *               continues from otherwise.
 * @param pushedFilterIndexes The positions of the filters that the reader pushes, among the
 *                            filters that were sent.
 * @param selectedIndexes The positions of the selected lookup predicates among the candidates, in
 *                        the order of the reader's selection, which is the order of the fields of
 *                        a parameter row. Spark rejects an empty or a duplicate selection.
 * @param parameterTypes The data type of each field of a parameter row: that of the parameter of
 *                       each selected predicate, in order.
 * @param plan The planned lookup, or None when the reader prunes columns, so that planning
 *             finishes after Spark prunes them.
 */
case class PythonDataSourceLookupSelection(
    reader: Array[Byte],
    pushedFilterIndexes: Seq[Int],
    selectedIndexes: Seq[Int],
    parameterTypes: Seq[DataType],
    plan: Option[PythonDataSourceLookupPlan])

/**
 * A lookup planned in Python.
 *
 * @param reader The planned lookup reader, pickled, which the executors use to look up rows.
 * @param arrowForm Whether the reader is a `DataSourceArrowLookupReader`, which takes and returns
 *                  Arrow batches rather than tuples.
 * @param parameterTypes The data type of each field of a parameter row.
 * @param readSchema The schema that `pruneColumns` returned, or None when the reader does not
 *                   prune columns and returns rows of the table schema.
 * @param description The description of the lookups, for `Scan.description`.
 * @param customMetrics The name and description of each custom metric of the lookups.
 * @param maxParameterRowsPerRequest The maximum number of parameter rows per request, which Spark
 *                                   checks to be positive.
 */
case class PythonDataSourceLookupPlan(
    reader: Array[Byte],
    arrowForm: Boolean,
    parameterTypes: Seq[DataType],
    readSchema: Option[StructType],
    description: String,
    customMetrics: Seq[(String, String)],
    maxParameterRowsPerRequest: Int)

object PythonDataSourceLookupPlan {
  /**
   * Receives the planned lookup that `finish_lookup_plan` in
   * `pyspark.sql.worker.plan_data_source_lookup` writes, after the pickled `reader`.
   */
  def receive(
      dataIn: DataInputStream,
      reader: Array[Byte],
      parameterTypes: Seq[DataType]): PythonDataSourceLookupPlan = {
    // Receive whether the reader takes and returns Arrow batches, sent as 1 or 0.
    val arrowForm = dataIn.readInt() != 0

    // Receive the read schema, if the reader pruned the columns.
    val readSchema = Option.when(dataIn.readInt() != 0) {
      val schemaJson = PythonWorkerUtils.readUTF(dataIn)
      DataType.fromJson(schemaJson) match {
        case schema: StructType => schema
        case other => throw QueryCompilationErrors.schemaIsNotStructTypeError(schemaJson, other)
      }
    }

    // Receive the description and the custom metrics.
    val description = PythonWorkerUtils.readUTF(dataIn)
    val customMetrics = Seq.fill(dataIn.readInt()) {
      val name = PythonWorkerUtils.readUTF(dataIn)
      name -> PythonWorkerUtils.readUTF(dataIn)
    }
    // A custom metric of the source must not take the name of a metric that Spark reports for
    // every Python data source scan, or one would hide the other.
    customMetrics.map(_._1).find(PythonSQLMetrics.pythonSizeMetricsDesc.contains).foreach {
      name =>
        throw QueryCompilationErrors.pythonDataSourceError(
          action = "plan",
          tpe = "lookup",
          msg = s"supportedCustomMetrics() returned the metric '$name', whose name Spark " +
            "reserves for the metrics of every Python data source scan: " +
            PythonSQLMetrics.pythonSizeMetricsDesc.keys.toSeq.sorted.mkString(", ") + ".")
    }

    // Receive the maximum number of parameter rows per request.
    val maxParameterRowsPerRequest = dataIn.readInt()

    PythonDataSourceLookupPlan(
      reader = reader,
      arrowForm = arrowForm,
      parameterTypes = parameterTypes,
      readSchema = readSchema,
      description = description,
      customMetrics = customMetrics,
      maxParameterRowsPerRequest = maxParameterRowsPerRequest)
  }

  /** Receives the pickled reader, or the exception that the Python worker raised. */
  private[python] def receiveReader(dataIn: DataInputStream): Array[Byte] = {
    val length = dataIn.readInt()
    if (length == SpecialLengths.PYTHON_EXCEPTION_THROWN) {
      val msg = PythonWorkerUtils.readUTF(dataIn)
      throw QueryCompilationErrors.pythonDataSourceError(
        action = "plan", tpe = "lookup", msg = msg)
    }
    PythonWorkerUtils.readBytes(length, dataIn)
  }

  // The planning passes of `pyspark.sql.worker.plan_data_source_lookup`.
  private[python] val PLAN_SELECT = 0
  private[python] val PLAN_FINISH = 1
}

/**
 * Plan a lookup on a Python data source, up to the selection of the lookup predicates.
 *
 * @param dataSource a Python data source instance
 * @param schema schema of the Python data source
 * @param filters the filters to push down to the lookup reader
 * @param candidates the lookup predicates that Spark offers
 */
private class UserDefinedPythonDataSourceLookupPlanRunner(
    dataSource: PythonFunction,
    schema: StructType,
    filters: Seq[Filter],
    candidates: Seq[V2Predicate])
    extends PythonPlannerRunner[PythonDataSourceLookupSelection](dataSource) {
  import UserDefinedPythonDataSourceLookupPlanRunner._

  private val serializedFilters = new PythonDataSourceFilters(schema, filters)

  // Each candidate, and the data type of its parameter. Spark offers each one as a comparison of
  // a top-level column with a lookup parameter, as `SupportsExternalLookup` documents.
  private val (serializedCandidates, parameterTypes) = candidates.map { candidate =>
    candidate.children() match {
      case Array(column: NamedReference, parameter: LookupParameter)
          if lookupPredicateNames.contains(candidate.name()) =>
        val serialized = SerializedLookupCandidate(
          candidate.name(), column.fieldNames().toImmutableArraySeq, parameter.dataType().json)
        (serialized, parameter.dataType())
      case _ =>
        throw SparkException.internalError(
          s"Unexpected lookup predicate candidate: ${candidate.describe()}")
    }
  }.unzip

  // See the logic in `pyspark.sql.worker.plan_data_source_lookup.py`.
  override val workerModule = "pyspark.sql.worker.plan_data_source_lookup"

  override protected def runnerConf: Map[String, String] = {
    super.runnerConf ++ SQLConf.get.pythonDataSourceProfiler.map(p =>
      Map(SQLConf.PYTHON_DATA_SOURCE_PROFILER.key -> p)
    ).getOrElse(Map.empty)
  }

  override protected def writeToPython(dataOut: DataOutputStream, pickler: Pickler): Unit = {
    // Send the planning pass
    dataOut.writeInt(PythonDataSourceLookupPlan.PLAN_SELECT)

    // Send Python data source
    PythonWorkerUtils.writePythonFunction(dataSource, dataOut)

    // Send schema
    PythonWorkerUtils.writeUTF(schema.json, dataOut)

    // Send the filters and the candidate lookup predicates
    PythonWorkerUtils.writeUTF(serializedFilters.toJson, dataOut)
    PythonWorkerUtils.writeUTF(mapper.writeValueAsString(serializedCandidates), dataOut)

    // Send configurations
    dataOut.writeBoolean(SQLConf.get.pythonFilterPushDown)
  }

  override protected def receiveFromPython(
      dataIn: DataInputStream): PythonDataSourceLookupSelection = {
    // Receive the pickled lookup reader or an exception raised in Python worker.
    val reader = PythonDataSourceLookupPlan.receiveReader(dataIn)

    // Receive the pushed filters and the selected candidates, as lists of indices.
    val pushedFilterIndexes =
      Seq.fill(dataIn.readInt())(serializedFilters.filterIndex(dataIn.readInt()))
    val selectedIndexes = Seq.fill(dataIn.readInt())(dataIn.readInt())
    val selectedParameterTypes = selectedIndexes.map(parameterTypes)

    // Receive the planned lookup, unless the reader prunes columns, sent after 1 or 0.
    val plan = Option.when(dataIn.readInt() != 0) {
      PythonDataSourceLookupPlan.receive(dataIn, reader, selectedParameterTypes)
    }

    PythonDataSourceLookupSelection(
      reader = reader,
      pushedFilterIndexes = pushedFilterIndexes,
      selectedIndexes = selectedIndexes,
      parameterTypes = selectedParameterTypes,
      plan = plan)
  }
}

/**
 * Finish planning the lookup of a Python data source whose reader prunes columns.
 *
 * @param reader the lookup reader after the selection of the lookup predicates
 * @param parameterTypes the data type of each field of a parameter row
 * @param requiredSchema the columns that Spark requires, or None when Spark did not prune them
 */
private class UserDefinedPythonDataSourceLookupFinishRunner(
    reader: PythonFunction,
    parameterTypes: Seq[DataType],
    requiredSchema: Option[StructType])
    extends PythonPlannerRunner[PythonDataSourceLookupPlan](reader) {

  // See the logic in `pyspark.sql.worker.plan_data_source_lookup.py`.
  override val workerModule = "pyspark.sql.worker.plan_data_source_lookup"

  override protected def runnerConf: Map[String, String] = {
    super.runnerConf ++ SQLConf.get.pythonDataSourceProfiler.map(p =>
      Map(SQLConf.PYTHON_DATA_SOURCE_PROFILER.key -> p)
    ).getOrElse(Map.empty)
  }

  override protected def writeToPython(dataOut: DataOutputStream, pickler: Pickler): Unit = {
    // Send the planning pass
    dataOut.writeInt(PythonDataSourceLookupPlan.PLAN_FINISH)

    // Send the lookup reader
    PythonWorkerUtils.writePythonFunction(reader, dataOut)

    // Send the required columns, if Spark pruned them
    dataOut.writeBoolean(requiredSchema.isDefined)
    requiredSchema.foreach(schema => PythonWorkerUtils.writeUTF(schema.json, dataOut))
  }

  override protected def receiveFromPython(dataIn: DataInputStream): PythonDataSourceLookupPlan = {
    val plannedReader = PythonDataSourceLookupPlan.receiveReader(dataIn)
    PythonDataSourceLookupPlan.receive(dataIn, plannedReader, parameterTypes)
  }
}

private object UserDefinedPythonDataSourceLookupPlanRunner {
  // The names of the predicates that Spark offers as lookup candidates.
  private val lookupPredicateNames = Set("=", "<=>", "<", "<=", ">", ">=")

  /**
   * A candidate lookup predicate, as `pyspark.sql.worker.plan_data_source_lookup` reads it: the
   * name of the predicate, the column it compares, and the JSON of the data type of its parameter.
   */
  private case class SerializedLookupCandidate(
      op: String,
      columnPath: Seq[String],
      dataType: String)

  private val mapper = new ObjectMapper().registerModules(DefaultScalaModule)
}

case class PythonDataSourceReadInfo(
    func: Array[Byte],
    partitions: Seq[Array[Byte]])

object PythonDataSourceReadInfo {
  def receive(dataIn: DataInputStream): PythonDataSourceReadInfo = {
    // Receive the picked reader or an exception raised in Python worker.
    val length = dataIn.readInt()
    if (length == SpecialLengths.PYTHON_EXCEPTION_THROWN) {
      val msg = PythonWorkerUtils.readUTF(dataIn)
      throw QueryCompilationErrors.pythonDataSourceError(
        action = "initialize",
        tpe = "reader",
        msg = msg
      )
    }

    // Receive the pickled 'read' function.
    val pickledFunction: Array[Byte] = PythonWorkerUtils.readBytes(length, dataIn)

    // Receive the list of partitions, if any.
    val pickledPartitions = ArrayBuffer.empty[Array[Byte]]
    val numPartitions = dataIn.readInt()
    if (numPartitions == SpecialLengths.PYTHON_EXCEPTION_THROWN) {
      val msg = PythonWorkerUtils.readUTF(dataIn)
      throw QueryCompilationErrors.pythonDataSourceError(
        action = "generate",
        tpe = "read partitions",
        msg = msg
      )
    }
    for (_ <- 0 until numPartitions) {
      val pickledPartition: Array[Byte] = PythonWorkerUtils.readBytes(dataIn)
      pickledPartitions.append(pickledPartition)
    }

    PythonDataSourceReadInfo(func = pickledFunction, partitions = pickledPartitions.toSeq)
  }
}

/**
 * Send information to a Python process to plan a Python data source read.
 *
 * @param func a Python data source instance
 * @param inputSchema input schema to the data source read from its child plan
 * @param outputSchema output schema of the Python data source
 */
private class UserDefinedPythonDataSourceReadRunner(
    func: PythonFunction,
    inputSchema: StructType,
    outputSchema: StructType,
    isStreaming: Boolean) extends PythonPlannerRunner[PythonDataSourceReadInfo](func) {

  // See the logic in `pyspark.sql.worker.plan_data_source_read.py`.
  override val workerModule = "pyspark.sql.worker.plan_data_source_read"

  override protected def runnerConf: Map[String, String] = {
    super.runnerConf ++ SQLConf.get.pythonDataSourceProfiler.map(p =>
      Map(SQLConf.PYTHON_DATA_SOURCE_PROFILER.key -> p)
    ).getOrElse(Map.empty)
  }

  override protected def writeToPython(dataOut: DataOutputStream, pickler: Pickler): Unit = {
    // Send Python data source
    PythonWorkerUtils.writePythonFunction(func, dataOut)

    // Send input schema
    PythonWorkerUtils.writeUTF(inputSchema.json, dataOut)

    // Send output schema
    PythonWorkerUtils.writeUTF(outputSchema.json, dataOut)

    // Send configurations
    dataOut.writeInt(SQLConf.get.arrowMaxRecordsPerBatch)
    dataOut.writeBoolean(SQLConf.get.pythonFilterPushDown)
    dataOut.writeBoolean(SQLConf.get.pythonLimitPushDown)

    dataOut.writeBoolean(isStreaming)
    dataOut.writeBoolean(SQLConf.get.pysparkBinaryAsBytes)
  }

  override protected def receiveFromPython(dataIn: DataInputStream): PythonDataSourceReadInfo = {
    PythonDataSourceReadInfo.receive(dataIn)
  }
}

/**
 * Hold the results of running [[UserDefinedPythonDataSourceWriteRunner]].
 */
case class PythonDataSourceWriteInfo(func: Array[Byte], writer: Array[Byte])

/**
 * A runner that creates a Python data source writer instance and returns a Python function
 * to be used to write data into the data source.
 */
private class UserDefinedPythonDataSourceWriteRunner(
    dataSourceCls: PythonFunction,
    provider: String,
    inputSchema: StructType,
    options: Map[String, String],
    overwrite: Boolean,
    isStreaming: Boolean) extends PythonPlannerRunner[PythonDataSourceWriteInfo](dataSourceCls) {

  override val workerModule: String = "pyspark.sql.worker.write_into_data_source"

  override protected def runnerConf: Map[String, String] = {
    super.runnerConf ++ SQLConf.get.pythonDataSourceProfiler.map(p =>
      Map(SQLConf.PYTHON_DATA_SOURCE_PROFILER.key -> p)
    ).getOrElse(Map.empty)
  }

  override protected def writeToPython(dataOut: DataOutputStream, pickler: Pickler): Unit = {
    // Send the Python data source class.
    PythonWorkerUtils.writePythonFunction(dataSourceCls, dataOut)

    // Send the provider name
    PythonWorkerUtils.writeUTF(provider, dataOut)

    // Send the input schema
    PythonWorkerUtils.writeUTF(inputSchema.json, dataOut)

    // Send the return type
    PythonWorkerUtils.writeUTF(UserDefinedPythonDataSource.writeOutputSchema.json, dataOut)

    // Send the options
    dataOut.writeInt(options.size)
    options.iterator.foreach { case (key, value) =>
      PythonWorkerUtils.writeUTF(key, dataOut)
      PythonWorkerUtils.writeUTF(value, dataOut)
    }

    // Send the `overwrite` flag
    dataOut.writeBoolean(overwrite)

    dataOut.writeBoolean(isStreaming)
    dataOut.writeBoolean(SQLConf.get.pysparkBinaryAsBytes)
  }

  override protected def receiveFromPython(
      dataIn: DataInputStream): PythonDataSourceWriteInfo = {

    // Receive the picked UDF or an exception raised in Python worker.
    val length = dataIn.readInt()
    if (length == SpecialLengths.PYTHON_EXCEPTION_THROWN) {
      val msg = PythonWorkerUtils.readUTF(dataIn)
      throw QueryCompilationErrors.pythonDataSourceError(
        action = "initialize", tpe = "writer", msg = msg)
    }

    // Receive the pickled data source write function.
    val writeUdf: Array[Byte] = PythonWorkerUtils.readBytes(length, dataIn)

    // Receive the pickled instance of the data source writer.
    val writer: Array[Byte] = PythonWorkerUtils.readBytes(dataIn)

    PythonDataSourceWriteInfo(func = writeUdf, writer = writer)
  }
}

/**
 * A runner that takes a Python data source writer and a list of commit messages,
 * and invokes the `commit` or `abort` method of the writer in Python.
 */
private class UserDefinedPythonDataSourceCommitRunner(
    dataSourceCls: PythonFunction,
    writer: Array[Byte],
    messages: Array[WriterCommitMessage],
    abort: Boolean) extends PythonPlannerRunner[Unit](dataSourceCls) {
  override val workerModule: String = "pyspark.sql.worker.commit_data_source_write"

  override protected def runnerConf: Map[String, String] = {
    super.runnerConf ++ SQLConf.get.pythonDataSourceProfiler.map(p =>
      Map(SQLConf.PYTHON_DATA_SOURCE_PROFILER.key -> p)
    ).getOrElse(Map.empty)
  }

  override protected def writeToPython(dataOut: DataOutputStream, pickler: Pickler): Unit = {
    // Send the Python data source writer.
    PythonWorkerUtils.writeBytes(writer, dataOut)

    // Send the commit messages.
    dataOut.writeInt(messages.length)
    messages.foreach { message =>
      // Commit messages can be null if there are task failures.
      if (message == null) {
        dataOut.writeInt(SpecialLengths.NULL)
      } else {
        PythonWorkerUtils.writeBytes(
          message.asInstanceOf[PythonWriterCommitMessage].pickledMessage, dataOut)
      }
    }

    // Send whether to invoke `abort` instead of `commit`.
    dataOut.writeBoolean(abort)
  }

  override protected def receiveFromPython(dataIn: DataInputStream): Unit = {
    // Receive any exceptions thrown in the Python worker.
    val code = dataIn.readInt()
    if (code == SpecialLengths.PYTHON_EXCEPTION_THROWN) {
      val msg = PythonWorkerUtils.readUTF(dataIn)
      throw QueryCompilationErrors.pythonDataSourceError(
        action = "commit or abort", tpe = "write", msg = msg)
    }
    assert(code == 0, s"Python commit job should run successfully, but got exit code: $code")
  }
}
