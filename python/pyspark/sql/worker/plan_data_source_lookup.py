#
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

import json
from typing import IO, Any, Dict, List, Type

from pyspark.errors import PySparkAssertionError, PySparkValueError
from pyspark.logger.worker_io import capture_outputs
from pyspark.serializers import UTF8Deserializer, read_bool, write_int
from pyspark.sql.datasource import (
    DataSource,
    DataSourceArrowLookupReader,
    DataSourceLookupReader,
    EqualNullSafe,
    EqualTo,
    Filter,
    GreaterThan,
    GreaterThanOrEqual,
    LessThan,
    LessThanOrEqual,
    LookupParameter,
)
from pyspark.sql.types import StructType, _parse_datatype_json_string
from pyspark.sql.worker.data_source_pushdown_filters import FilterRef, push_filters, read_filters
from pyspark.sql.worker.utils import check_pushdown_not_disabled, worker_run
from pyspark.worker_util import (
    get_sock_file_to_executor,
    pickleSer,
    read_command,
)

utf8_deserializer = UTF8Deserializer()

# The filter class of a candidate lookup predicate, by the name of the DSv2 predicate that Spark
# offers for it.
lookup_predicates: Dict[str, Type[Filter]] = {
    "=": EqualTo,
    "<=>": EqualNullSafe,
    "<": LessThan,
    "<=": LessThanOrEqual,
    ">": GreaterThan,
    ">=": GreaterThanOrEqual,
}

# The bounds of a Java int, to which the maximum number of parameter rows per request is clamped.
INT_MIN = -(2**31)
INT_MAX = 2**31 - 1


def deserializeCandidate(jsonDict: dict) -> Filter:
    """
    Builds a candidate lookup predicate, a filter whose value is a new `LookupParameter`, from
    its JSON form `{"op": "=", "columnPath": ["id"], "dataType": "<data type JSON>"}`.
    """
    filter_cls: Any = lookup_predicates[jsonDict["op"]]
    return filter_cls(
        attribute=tuple(jsonDict["columnPath"]),
        value=LookupParameter(_parse_datatype_json_string(jsonDict["dataType"])),
    )


def select_lookup_predicates(reader: DataSourceLookupReader, candidates: List[Filter]) -> List[int]:
    """
    Calls `reader.selectLookupPredicates` and returns the indices of the selected candidates,
    in the order that the reader returned them.

    A duplicate selection keeps its duplicate index, and an empty selection an empty list: the
    JVM rejects both, with the same errors as for a Scala connector.
    """
    selected = reader.selectLookupPredicates(candidates)
    if not isinstance(selected, (list, tuple)):
        raise PySparkValueError(
            errorClass="DATA_SOURCE_INVALID_RETURN_TYPE",
            messageParameters={
                "type": type(selected).__name__,
                "name": type(reader).__name__ + ".selectLookupPredicates",
                "supported_types": "list",
            },
        )
    index_by_candidate = {FilterRef(c): i for i, c in enumerate(candidates)}
    selected_indices = []
    extraneous = []
    for predicate in selected:
        index = index_by_candidate.get(FilterRef(predicate))
        if index is None:
            extraneous.append(predicate)
        else:
            selected_indices.append(index)
    if extraneous:
        raise PySparkValueError(
            errorClass="DATA_SOURCE_EXTRANEOUS_LOOKUP_PREDICATES",
            messageParameters={
                "type": type(reader).__name__,
                "candidates": str(candidates),
                "extraneous": str(extraneous),
            },
        )
    return selected_indices


def max_parameter_rows_per_request(reader: DataSourceLookupReader) -> int:
    """
    Calls `reader.maxParameterRowsPerRequest` and checks that it returns an `int`. The JVM checks
    that the value is positive, as for a Scala connector, so a value out of the range of a Java
    int is clamped to it, keeping its sign.
    """
    max_rows = reader.maxParameterRowsPerRequest()
    # A bool is an int in Python, but never a meaningful number of rows.
    if not isinstance(max_rows, int) or isinstance(max_rows, bool):
        raise PySparkValueError(
            errorClass="DATA_SOURCE_INVALID_RETURN_TYPE",
            messageParameters={
                "type": type(max_rows).__name__,
                "name": type(reader).__name__ + ".maxParameterRowsPerRequest",
                "supported_types": "int",
            },
        )
    return min(max(max_rows, INT_MIN), INT_MAX)


def _main(infile: IO, outfile: IO) -> None:
    """
    Main method for planning a data source lookup.

    This process is invoked from the `UserDefinedPythonDataSourceLookupPlanRunner.runInPython`
    method, which `PythonScanBuilder.selectLookupPredicates` runs on the JVM while Spark plans a
    lookup join. This process is responsible for creating a `DataSourceLookupReader` object,
    planning the lookup with it, and sending the planned reader back to the JVM.

    The infile and outfile are connected to the JVM via a socket. The JVM sends the following
    information to this process via the socket:
    - a `DataSource` instance representing the data source
    - a `StructType` instance representing the schema of the data source
    - a list of filters to be pushed down, in the format of `data_source_pushdown_filters`
    - a list of candidate lookup predicates
    - whether filter pushdown is enabled

    This process then creates a `DataSourceLookupReader` instance by calling the `lookupReader`
    method on the `DataSource` instance. It pushes the filters down with `pushFilters`, when
    there are any, then calls `selectLookupPredicates` with the candidates, and then
    `maxParameterRowsPerRequest`, in the order in which Spark calls the methods of a Scala
    connector.

    The values sent back to the JVM, in order, are:
    - the pickled reader, as planned, which the executors use to look up rows.
    - whether the reader takes and returns Arrow batches (1 or 0).
    - the indices of the filters that the reader pushes.
    - the indices of the selected candidates, in the order of the reader's selection.
    - the maximum number of parameter rows per request.
    """
    # Receive the data source instance.
    data_source = read_command(pickleSer, infile)
    if not isinstance(data_source, DataSource):
        raise PySparkAssertionError(
            errorClass="DATA_SOURCE_TYPE_MISMATCH",
            messageParameters={
                "expected": "a Python data source instance of type 'DataSource'",
                "actual": f"'{type(data_source).__name__}'",
            },
        )

    # Receive the data source schema.
    schema_json = utf8_deserializer.loads(infile)
    schema = _parse_datatype_json_string(schema_json)
    if not isinstance(schema, StructType):
        raise PySparkAssertionError(
            errorClass="DATA_SOURCE_TYPE_MISMATCH",
            messageParameters={
                "expected": "a schema of type 'StructType'",
                "actual": f"'{type(schema).__name__}'",
            },
        )

    with capture_outputs():
        # Get the lookup reader.
        reader = data_source.lookupReader(schema=schema)
        # Validate the lookup reader.
        if not isinstance(reader, DataSourceLookupReader):
            raise PySparkAssertionError(
                errorClass="DATA_SOURCE_TYPE_MISMATCH",
                messageParameters={
                    "expected": "an instance of DataSourceLookupReader",
                    "actual": f"'{type(reader).__name__}'",
                },
            )

        # Receive the filters and the candidate lookup predicates.
        filters = read_filters(infile)
        candidates = [deserializeCandidate(c) for c in json.loads(utf8_deserializer.loads(infile))]
        enable_filter_pushdown = read_bool(infile)

        # Do not silently ignore a pushFilters method while filter pushdown is disabled. Spark
        # never pushes a limit into a lookup, and a lookup reader has no pushLimit.
        check_pushdown_not_disabled(
            reader, enable_filter_pushdown=enable_filter_pushdown, enable_limit_pushdown=False
        )

        # Plan the lookup, in the order in which Spark calls a Scala connector: filter pushdown,
        # then the selection of the lookup predicates, then the request size.
        pushed_filter_indices = push_filters(reader, filters)
        selected_indices = select_lookup_predicates(reader, candidates)
        max_rows = max_parameter_rows_per_request(reader)
        is_arrow = isinstance(reader, DataSourceArrowLookupReader)

    # Return the planned reader. It is pickled before anything else is written, so that a reader
    # that cannot be pickled fails with the error of the pickler instead of a malformed reply.
    pickleSer._write_with_length(reader, outfile)

    # Return whether the reader takes and returns Arrow batches, as 1 or 0.
    write_int(int(is_arrow), outfile)

    # Return the pushed filter indices.
    write_int(len(pushed_filter_indices), outfile)
    for index in pushed_filter_indices:
        write_int(index, outfile)

    # Return the selected candidate indices, in order.
    write_int(len(selected_indices), outfile)
    for index in selected_indices:
        write_int(index, outfile)

    # Return the maximum number of parameter rows per request.
    write_int(max_rows, outfile)


def main(infile: IO, outfile: IO) -> None:
    worker_run(_main, infile, outfile)


if __name__ == "__main__":
    with get_sock_file_to_executor() as sock_file:
        main(sock_file, sock_file)
