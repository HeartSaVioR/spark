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
from abc import ABC, abstractmethod
from collections import UserDict
from collections.abc import MutableMapping
from dataclasses import dataclass
from typing import (
    TYPE_CHECKING,
    Any,
    Dict,
    Iterable,
    Iterator,
    List,
    Optional,
    Sequence,
    Tuple,
    Type,
    Union,
)

from pyspark.errors import PySparkNotImplementedError
from pyspark.sql import Row
from pyspark.sql.streaming.datasource import ReadAllAvailable, ReadLimit
from pyspark.sql.types import DataType, StructType

if TYPE_CHECKING:
    from pyarrow import RecordBatch

    from pyspark.sql.session import SparkSession

__all__ = [
    "DataSource",
    "DataSourceReader",
    "DataSourceLookupReader",
    "DataSourceArrowLookupReader",
    "DataSourceStreamReader",
    "DataSourceWriter",
    "DataSourceArrowWriter",
    "DataSourceStreamWriter",
    "DataSourceStreamArrowWriter",
    "SimpleDataSourceStreamReader",
    "DataSourceRegistration",
    "InputPartition",
    "WriterCommitMessage",
    "Filter",
    "EqualTo",
    "EqualNullSafe",
    "GreaterThan",
    "GreaterThanOrEqual",
    "LessThan",
    "LessThanOrEqual",
    "In",
    "IsNull",
    "IsNotNull",
    "Not",
    "StringStartsWith",
    "StringEndsWith",
    "StringContains",
    "LookupParameter",
]


class DataSource(ABC):
    """
    A base class for data sources.

    This class represents a custom data source that allows for reading from and/or
    writing to it. The data source provides methods to create readers and writers
    for reading and writing data, respectively. At least one of the methods
    :meth:`DataSource.reader` or :meth:`DataSource.writer` must be implemented
    by any subclass to make the data source either readable or writable (or both).

    After implementing this interface, you can start to load your data source using
    ``spark.read.format(...).load()`` and save data using ``df.write.format(...).save()``.

    .. versionadded:: 4.0.0
    """

    def __init__(self, options: MutableMapping[str, str]) -> None:
        """
        Initializes the data source with user-provided options.

        Parameters
        ----------
        options : dict
            A case-insensitive dictionary representing the options for this data source.

        Notes
        -----
        This method should not be overridden.
        """
        self.options = options

    @classmethod
    def name(cls) -> str:
        """
        Returns a string represents the format name of this data source.

        By default, it is the class name of the data source. It can be overridden to
        provide a customized short name for the data source.

        Examples
        --------
        >>> def name(cls):
        ...     return "my_data_source"
        """
        return cls.__name__

    def schema(self) -> Union[StructType, str]:
        """
        Returns the schema of the data source.

        It can refer any field initialized in the :meth:`DataSource.__init__` method
        to infer the data source's schema when users do not explicitly specify it.
        This method is invoked once when calling ``spark.read.format(...).load()``
        to get the schema for a data source read operation. If this method is not
        implemented, and a user does not provide a schema when reading the data source,
        an exception will be thrown.

        Returns
        -------
        schema : :class:`StructType` or str
            The schema of this data source or a DDL string represents the schema

        Examples
        --------
        Returns a DDL string:

        >>> def schema(self):
        ...    return "a INT, b STRING"

        Returns a :class:`StructType`:

        >>> def schema(self):
        ...   return StructType().add("a", "int").add("b", "string")
        """
        raise PySparkNotImplementedError(
            errorClass="NOT_IMPLEMENTED",
            messageParameters={"feature": "schema"},
        )

    def reader(self, schema: StructType) -> "DataSourceReader":
        """
        Returns a :class:`DataSourceReader` instance for reading data.

        The implementation is required for readable data sources.

        Parameters
        ----------
        schema : :class:`StructType`
            The schema of the data to be read.

        Returns
        -------
        reader : :class:`DataSourceReader`
            A reader instance for this data source.
        """
        raise PySparkNotImplementedError(
            errorClass="NOT_IMPLEMENTED",
            messageParameters={"feature": "reader"},
        )

    def writer(self, schema: StructType, overwrite: bool) -> "DataSourceWriter":
        """
        Returns a :class:`DataSourceWriter` instance for writing data.

        The implementation is required for writable data sources.

        Parameters
        ----------
        schema : :class:`StructType`
            The schema of the data to be written.
        overwrite : bool
            A flag indicating whether to overwrite existing data when writing to the data source.

        Returns
        -------
        writer : :class:`DataSourceWriter`
            A writer instance for this data source.
        """
        raise PySparkNotImplementedError(
            errorClass="NOT_IMPLEMENTED",
            messageParameters={"feature": "writer"},
        )

    def streamWriter(self, schema: StructType, overwrite: bool) -> "DataSourceStreamWriter":
        """
        Returns a :class:`DataSourceStreamWriter` instance for writing data into a streaming sink.

        The implementation is required for writable streaming data sources.

        Parameters
        ----------
        schema : :class:`StructType`
            The schema of the data to be written.
        overwrite : bool
            A flag indicating whether to overwrite existing data when writing current microbatch.

        Returns
        -------
        writer : :class:`DataSourceStreamWriter`
            A writer instance for writing data into a streaming sink.
        """
        raise PySparkNotImplementedError(
            errorClass="NOT_IMPLEMENTED",
            messageParameters={"feature": "streamWriter"},
        )

    def simpleStreamReader(self, schema: StructType) -> "SimpleDataSourceStreamReader":
        """
        Returns a :class:`SimpleDataSourceStreamReader` instance for reading data.

        One of simpleStreamReader() and streamReader() must be implemented for readable streaming
        data source. Spark will check whether streamReader() is implemented, if yes, create a
        DataSourceStreamReader to read data. simpleStreamReader() will only be invoked when
        streamReader() is not implemented.

        Parameters
        ----------
        schema : :class:`StructType`
            The schema of the data to be read.

        Returns
        -------
        reader : :class:`SimpleDataSourceStreamReader`
            A reader instance for this data source.
        """
        raise PySparkNotImplementedError(
            errorClass="NOT_IMPLEMENTED",
            messageParameters={"feature": "simpleStreamReader"},
        )

    def streamReader(self, schema: StructType) -> "DataSourceStreamReader":
        """
        Returns a :class:`DataSourceStreamReader` instance for reading streaming data.

        One of simpleStreamReader() and streamReader() must be implemented for readable streaming
        data source.

        Parameters
        ----------
        schema : :class:`StructType`
            The schema of the data to be read.

        Returns
        -------
        reader : :class:`DataSourceStreamReader`
            A reader instance for this streaming data source.
        """
        raise PySparkNotImplementedError(
            errorClass="NOT_IMPLEMENTED",
            messageParameters={"feature": "streamReader"},
        )

    def lookupReader(self, schema: StructType) -> "DataSourceLookupReader":
        """
        Returns a :class:`DataSourceLookupReader` instance that serves lookup joins on this
        data source.

        The implementation is required for data sources that Spark reads by lookups, as the
        static side of a stream-static join. For each batch of stream rows, Spark then sends
        the join keys to the reader and joins the rows that it returns, instead of reading the
        whole data source.

        Spark detects lookup support by whether the data source class overrides this method:

        - A data source that overrides both :meth:`reader` and this method serves batch reads
          and lookups. Spark reads it by lookups only in a join whose lookup side carries the
          `EXTERNAL_LOOKUP` hint, such as ``df.hint("EXTERNAL_LOOKUP")``, and by batch reads
          otherwise.
        - A data source that overrides this method but not :meth:`reader` is lookup-only.
          Spark reads it by lookups in every stream-static join, with no hint, and rejects a
          batch read of it.

        .. versionadded:: 4.5.0

        Parameters
        ----------
        schema : :class:`StructType`
            The schema of the data to be looked up.

        Returns
        -------
        reader : :class:`DataSourceLookupReader`
            A lookup reader instance for this data source.
        """
        raise PySparkNotImplementedError(
            errorClass="NOT_IMPLEMENTED",
            messageParameters={"feature": "lookupReader"},
        )


ColumnPath = Tuple[str, ...]
"""
A tuple of strings representing a column reference.

For example, `("a", "b", "c")` represents the column `a.b.c`.

.. versionadded:: 4.1.0
"""


@dataclass(frozen=True)
class Filter(ABC):
    """
    The base class for filters used for filter pushdown, and for the candidate predicates
    that :meth:`DataSourceLookupReader.selectLookupPredicates` receives. In a candidate, the
    value is a :class:`LookupParameter` rather than a literal.

    .. versionadded:: 4.1.0

    Notes
    -----
    Column references are represented as a tuple of strings. For example:

    +----------------+----------------------+
    | Column         | Representation       |
    +----------------+----------------------+
    | `col1`         | `("col1",)`          |
    | `a.b.c`        | `("a", "b", "c")`    |
    +----------------+----------------------+

    Literal values are represented as Python objects of types such as
    `int`, `float`, `str`, `bool`, `datetime`, etc.
    See `Data Types <https://spark.apache.org/docs/latest/sql-ref-datatypes.html>`_
    for more information about how values are represented in Python.

    Examples
    --------
    Supported filters

    +---------------------+--------------------------------------------+
    | SQL filter          | Representation                             |
    +---------------------+--------------------------------------------+
    | `a.b.c = 1`         | `EqualTo(("a", "b", "c"), 1)`              |
    | `a = 1`             | `EqualTo(("a",), 1)`                       |
    | `a = 'hi'`          | `EqualTo(("a",), "hi")`                    |
    | `a = array(1, 2)`   | `EqualTo(("a",), [1, 2])`                  |
    | `a`                 | `EqualTo(("a",), True)`                    |
    | `not a`             | `Not(EqualTo(("a",), True))`               |
    | `a <> 1`            | `Not(EqualTo(("a",), 1))`                  |
    | `a > 1`             | `GreaterThan(("a",), 1)`                   |
    | `a >= 1`            | `GreaterThanOrEqual(("a",), 1)`            |
    | `a < 1`             | `LessThan(("a",), 1)`                      |
    | `a <= 1`            | `LessThanOrEqual(("a",), 1)`               |
    | `a in (1, 2, 3)`    | `In(("a",), (1, 2, 3))`                    |
    | `a is null`         | `IsNull(("a",))`                           |
    | `a is not null`     | `IsNotNull(("a",))`                        |
    | `a like 'abc%'`     | `StringStartsWith(("a",), "abc")`          |
    | `a like '%abc'`     | `StringEndsWith(("a",), "abc")`            |
    | `a like '%abc%'`    | `StringContains(("a",), "abc")`            |
    +---------------------+--------------------------------------------+

    Unsupported filters
    - `a = b`
    - `f(a, b) = 1`
    - `a % 2 = 1`
    - `a[0] = 1`
    - `a < 0 or a > 1`
    - `a like 'c%c%'`
    - `a ilike 'hi'`
    - `a = 'hi' collate zh`
    """


@dataclass(frozen=True)
class EqualTo(Filter):
    """
    A filter that evaluates to `True` iff the column evaluates to a value
    equal to `value`.
    """

    attribute: ColumnPath
    value: Any


@dataclass(frozen=True)
class EqualNullSafe(Filter):
    """
    Performs equality comparison, similar to EqualTo. However, this differs from EqualTo
    in that it returns `true` (rather than NULL) if both inputs are NULL, and `false`
    (rather than NULL) if one of the input is NULL and the other is not NULL.
    """

    attribute: ColumnPath
    value: Any


@dataclass(frozen=True)
class GreaterThan(Filter):
    """
    A filter that evaluates to `True` iff the attribute evaluates to a value
    greater than `value`.
    """

    attribute: ColumnPath
    value: Any


@dataclass(frozen=True)
class GreaterThanOrEqual(Filter):
    """
    A filter that evaluates to `True` iff the attribute evaluates to a value
    greater than or equal to `value`.
    """

    attribute: ColumnPath
    value: Any


@dataclass(frozen=True)
class LessThan(Filter):
    """
    A filter that evaluates to `True` iff the attribute evaluates to a value
    less than `value`.
    """

    attribute: ColumnPath
    value: Any


@dataclass(frozen=True)
class LessThanOrEqual(Filter):
    """
    A filter that evaluates to `True` iff the attribute evaluates to a value
    less than or equal to `value`.
    """

    attribute: ColumnPath
    value: Any


@dataclass(frozen=True)
class In(Filter):
    """
    A filter that evaluates to `True` iff the attribute evaluates to one of the values
    in the array.
    """

    attribute: ColumnPath
    value: Tuple[Any, ...]


@dataclass(frozen=True)
class IsNull(Filter):
    """
    A filter that evaluates to `True` iff the attribute evaluates to null.
    """

    attribute: ColumnPath


@dataclass(frozen=True)
class IsNotNull(Filter):
    """
    A filter that evaluates to `True` iff the attribute evaluates to a non-null value.
    """

    attribute: ColumnPath


@dataclass(frozen=True)
class Not(Filter):
    """
    A filter that evaluates to `True` iff `child` is evaluated to `False`.
    """

    child: Filter


@dataclass(frozen=True)
class StringStartsWith(Filter):
    """
    A filter that evaluates to `True` iff the attribute evaluates to
    a string that starts with `value`.
    """

    attribute: ColumnPath
    value: str


@dataclass(frozen=True)
class StringEndsWith(Filter):
    """
    A filter that evaluates to `True` iff the attribute evaluates to
    a string that ends with `value`.
    """

    attribute: ColumnPath
    value: str


@dataclass(frozen=True)
class StringContains(Filter):
    """
    A filter that evaluates to `True` iff the attribute evaluates to
    a string that contains the string `value`.
    """

    attribute: ColumnPath
    value: str


@dataclass(frozen=True, eq=False)
class LookupParameter:
    """
    A value that Spark binds at run time in a candidate lookup predicate, such as the `?` in
    `tenant = ?`. Its values arrive in :meth:`DataSourceLookupReader.lookup`.

    Each candidate predicate has its own instance, and two instances are never equal, so two
    candidates of the same shape, such as `id = ?` from `t.id = s.a AND t.id = s.b`, are
    distinct.

    .. versionadded:: 4.5.0

    Attributes
    ----------
    dataType : :class:`DataType`
        The Spark SQL data type of the value.
    """

    dataType: DataType


class InputPartition:
    """
    A base class representing an input partition returned by the `partitions()`
    method of :class:`DataSourceReader`.

    .. versionadded:: 4.0.0

    Notes
    -----
    This class must be picklable.

    Examples
    --------
    Use the default input partition implementation:

    >>> def partitions(self):
    ...     return [InputPartition(1)]

    Subclass the input partition class:

    >>> from dataclasses import dataclass
    >>> @dataclass
    ... class RangeInputPartition(InputPartition):
    ...     start: int
    ...     end: int

    >>> def partitions(self):
    ...     return [RangeInputPartition(1, 3), RangeInputPartition(4, 6)]
    """

    def __init__(self, value: Any) -> None:
        self.value = value

    def __repr__(self) -> str:
        attributes = ", ".join([f"{k}={v!r}" for k, v in self.__dict__.items()])
        return f"{self.__class__.__name__}({attributes})"


class DataSourceReader(ABC):
    """
    A base class for data source readers. Data source readers are responsible for
    outputting data from a data source.

    .. versionadded:: 4.0.0
    """

    def pushFilters(self, filters: List["Filter"]) -> Iterable["Filter"]:
        """
        Called with the list of filters that can be pushed down to the data source.

        The list of filters should be interpreted as the AND of the elements.

        Filter pushdown allows the data source to handle a subset of filters. This
        can improve performance by reducing the amount of data that needs to be
        processed by Spark.

        This method may be called more than once during query planning, on separate reader
        instances (see the note below). By default, it returns all filters, indicating that no
        filters can be pushed down. Subclasses can override this method to implement filter
        pushdown.

        .. note::
            When limit pushdown is enabled (see :meth:`pushLimit`), planning may create
            additional reader instances and call this method on each with the same filters, so
            that a reader reaches the same state before a limit is pushed and read planning runs
            only after the limit is known. Implementations must therefore be deterministic --
            returning a different set of supported filters across calls fails the query -- and
            must not rely on side effects outside of `self`.

        It's recommended to implement this method only for data sources that natively
        support filtering, such as databases and GraphQL APIs.

        .. versionadded:: 4.1.0

        Parameters
        ----------
        filters : list of :class:`Filter`\\s

        Returns
        -------
        iterable of :class:`Filter`\\s
            Filters that still need to be evaluated by Spark post the data source
            scan. This includes unsupported filters and partially pushed filters.
            Every returned filter must be one of the input filters by reference.

        Side effects
        ------------
        This method is allowed to modify `self`. The object must remain picklable.
        Modifications to `self` are visible to the `partitions()` and `read()` methods.

        Examples
        --------
        Example filters and the resulting arguments passed to pushFilters:

        +-------------------------------+---------------------------------------------+
        | Filters                       | Pushdown Arguments                          |
        +-------------------------------+---------------------------------------------+
        | `a = 1 and b = 2`             | `[EqualTo(("a",), 1), EqualTo(("b",), 2)]`  |
        | `a = 1 or b = 2`              | `[]`                                        |
        | `a = 1 or (b = 2 and c = 3)`  | `[]`                                        |
        | `a = 1 and (b = 2 or c = 3)`  | `[EqualTo(("a",), 1)]`                      |
        +-------------------------------+---------------------------------------------+

        Implement pushFilters to support EqualTo filters only:

        >>> def pushFilters(self, filters):
        ...     for filter in filters:
        ...         if isinstance(filter, EqualTo):
        ...             # Save supported filter for handling in partitions() and read()
        ...             self.filters.append(filter)
        ...         else:
        ...             # Unsupported filter
        ...             yield filter
        """
        return filters

    def pushLimit(self, limit: int) -> bool:
        """
        Called with the maximum number of rows that the query needs from this data source.

        Limit pushdown allows the data source to fetch less data, for example by adding a
        `LIMIT` clause to a SQL query or a page size parameter to a REST request.

        This method is called once during query planning, before :meth:`partitions` and
        :meth:`read`. By default, it returns False, indicating that the limit cannot be
        pushed down. Subclasses can override this method to implement limit pushdown.

        :meth:`pushFilters` is called before this method only when the query has filters that
        Spark can push down; for a query without them, :meth:`pushFilters` is not called at
        all. This method may use state that :meth:`pushFilters` set when filters were pushed,
        but must not assume :meth:`pushFilters` ran: initialize defaults in `__init__` so this
        method works whether or not it did.

        A limit is only pushed down when every filter was pushed down, because Spark cannot
        apply a limit before a filter it still has to evaluate itself. To benefit from limit
        pushdown alongside filters, :meth:`pushFilters` should return an empty iterable.

        Pushing down a limit is only a hint: Spark always applies the limit again after the
        scan, so it is safe to return True even if `read()` yields more than `limit` rows.
        Returning True never causes the query to see fewer rows than it requires.

        .. versionadded:: 4.4.0

        Parameters
        ----------
        limit : int
            The maximum number of rows the query needs. Always positive: `LIMIT 0` is
            optimized into an empty relation and never reaches the data source.

        Returns
        -------
        bool
            True if the data source will use the limit to reduce the amount of data it
            reads, False otherwise.

        Side effects
        ------------
        This method is allowed to modify `self`. The object must remain picklable.
        Modifications to `self` are visible to the `partitions()` and `read()` methods
        only when this method returns True. When it returns False, planning proceeds as if
        `pushLimit` was never called -- `partitions()` and `read()` run on a reader that did
        not observe these modifications -- so any state they rely on must be initialized in
        `__init__` instead.

        Notes
        -----
        This method is only called when the configuration
        `spark.sql.python.limitPushdown.enabled` is set to true.

        Examples
        --------
        Implement pushLimit to fetch fewer rows from the data source. Initialize the limit in
        `__init__`, because :meth:`partitions` and :meth:`read` may run even when `pushLimit`
        was not called -- for a query without a limit, or when this method returned False:

        >>> class MyReader(DataSourceReader):
        ...     def __init__(self):
        ...         self.limit = None
        ...
        ...     def pushLimit(self, limit):
        ...         # Save the limit for handling in partitions() and read().
        ...         self.limit = limit
        ...         return True
        ...
        ...     def partitions(self):
        ...         # A limit can reduce the number of partitions, since every partition opens
        ...         # its own connection to the data source.
        ...         if self.limit is not None:
        ...             return [InputPartition(None)]
        ...         return [InputPartition(i) for i in range(16)]
        """
        return False

    def partitions(self) -> Sequence[InputPartition]:
        """
        Returns an iterator of partitions for this data source.

        Partitions are used to split data reading operations into parallel tasks.
        If this method returns N partitions, the query planner will create N tasks.
        Each task will execute :meth:`DataSourceReader.read` in parallel, using the respective
        partition value to read the data.

        This method is called once during query planning. By default, it returns a
        single partition with the value `InputPartition(None)`. Subclasses can override
        this method to return multiple partitions.

        It's recommended to override this method for better performance when reading
        large datasets.

        Returns
        -------
        sequence of :class:`InputPartition`\\s
            A sequence of partitions for this data source. Each partition value
            must be an instance of `InputPartition` or a subclass of it.

        Notes
        -----
        All partition values must be picklable objects.

        Examples
        --------
        Returns a list of integers:

        >>> def partitions(self):
        ...     return [InputPartition(1), InputPartition(2), InputPartition(3)]

        Returns a list of string:

        >>> def partitions(self):
        ...     return [InputPartition("a"), InputPartition("b"), InputPartition("c")]

        Returns a list of ranges:

        >>> class RangeInputPartition(InputPartition):
        ...    def __init__(self, start, end):
        ...        self.start = start
        ...        self.end = end

        >>> def partitions(self):
        ...     return [RangeInputPartition(1, 3), RangeInputPartition(5, 10)]
        """
        return [InputPartition(None)]

    @abstractmethod
    def read(self, partition: InputPartition) -> Union[Iterator[Tuple], Iterator["RecordBatch"]]:
        """
        Generates data for a given partition and returns an iterator of tuples or rows.

        This method is invoked once per partition to read the data. Implementing
        this method is required for readable data sources. You can initialize any
        non-serializable resources required for reading data from the data source
        within this method.

        Parameters
        ----------
        partition : InputPartition
            The partition to read. It must be one of the partition values returned by
            :meth:`DataSourceReader.partitions`.

        Returns
        -------
        iterator of tuples or PyArrow's `RecordBatch`
            An iterator of tuples or rows. Each tuple or row will be converted to a row
            in the final DataFrame.
            It can also return an iterator of PyArrow's `RecordBatch` if the data source
            supports it.

        Examples
        --------
        Yields a list of tuples:

        >>> def read(self, partition: InputPartition):
        ...     yield (partition.value, 0)
        ...     yield (partition.value, 1)

        Yields a list of rows:

        >>> def read(self, partition: InputPartition):
        ...     yield Row(partition=partition.value, value=0)
        ...     yield Row(partition=partition.value, value=1)

        Yields PyArrow RecordBatches:

        >>> def read(self, partition: InputPartition):
        ...     import pyarrow as pa
        ...     data = {
        ...         "partition": [partition.value] * 2,
        ...         "value": [0, 1]
        ...     }
        ...     table = pa.Table.from_pydict(data)
        ...     for batch in table.to_batches():
        ...         yield batch
        """
        ...


class DataSourceStreamReader(ABC):
    """
    A base class for streaming data source readers. Data source stream readers are responsible
    for outputting data from a streaming data source.

    .. versionadded:: 4.0.0
    """

    def initialOffset(self) -> dict:
        """
        Return the initial offset of the streaming data source.
        A new streaming query starts reading data from the initial offset.
        If Spark is restarting an existing query, it will restart from the check-pointed offset
        rather than the initial one.

        Returns
        -------
        dict
            A dict or recursive dict whose key and value are primitive types, which includes
            Integer, String and Boolean.

        Examples
        --------
        >>> def initialOffset(self):
        ...     return {"parititon-1": {"index": 3, "closed": True}, "partition-2": {"index": 5}}
        """
        raise PySparkNotImplementedError(
            errorClass="NOT_IMPLEMENTED",
            messageParameters={"feature": "initialOffset"},
        )

    def latestOffset(self, start: dict, limit: ReadLimit) -> dict:
        """
        Returns the most recent offset available given a read limit. The start offset can be used
        to figure out how much new data should be read given the limit.

        The `start` will be provided from the return value of :meth:`initialOffset()` for
        the very first micro-batch, and for subsequent micro-batches, the start offset is the
        ending offset from the previous micro-batch. The source can return the `start` parameter
        as it is, if there is no data to process.

        :class:`ReadLimit` can be used by the source to limit the amount of data returned in this
        call. The implementation should implement :meth:`getDefaultReadLimit()` to provide the
        proper :class:`ReadLimit` if the source can limit the amount of data returned based on the
        source options.

        The engine can still call :meth:`latestOffset()` with :class:`ReadAllAvailable` even if the
        source produces the different read limit from :meth:`getDefaultReadLimit()`, to respect the
        semantic of trigger. The source must always respect the given readLimit provided by the
        engine; e.g. if the readLimit is :class:`ReadAllAvailable`, the source must ignore the read
        limit configured through options.

        .. versionadded:: 4.2.0

        Parameters
        ----------
        start : dict
            The start offset of the microbatch to continue reading from.
        limit : :class:`ReadLimit`
            The limit on the amount of data to be returned by this call.

        Returns
        -------
        dict
            A dict or recursive dict whose key and value are primitive types, which includes
            Integer, String and Boolean.

        Examples
        --------
        >>> from pyspark.sql.streaming.datasource import ReadAllAvailable, ReadMaxRows
        >>> def latestOffset(self, start, limit):
        ...     # Assume the source has 10 new records between start and latest offset
        ...     if isinstance(limit, ReadAllAvailable):
        ...        return {"index": start["index"] + 10}
        ...     else:  # e.g., limit is ReadMaxRows(5)
        ...        return {"index": start["index"] + min(10, limit.maxRows)}
        """
        # NOTE: Previous Spark versions didn't have start offset and read limit parameters for this
        # method. While Spark will ensure the backward compatibility for existing data sources, the
        # new data sources are strongly encouraged to implement this new method signature.
        raise PySparkNotImplementedError(
            errorClass="NOT_IMPLEMENTED",
            messageParameters={"feature": "latestOffset"},
        )

    def getDefaultReadLimit(self) -> ReadLimit:
        """
        Returns the read limits potentially passed to the data source through options when creating
        the data source. See the built-in implementations of :class:`ReadLimit` for available read
        limits.

        Implementing this method is optional. By default, it returns :class:`ReadAllAvailable`,
        which means there is no limit on the amount of data returned by :meth:`latestOffset()`.

        .. versionadded:: 4.2.0
        """
        return ReadAllAvailable()

    def reportLatestOffset(self) -> Optional[dict]:
        """
        Returns the most recent offset available. The information is used to report the latest
        offset in the streaming query status.
        The source can return `None`, if there is no data to process or the source does not support
        to this method.

        .. versionadded:: 4.2.0

        Returns
        -------
        dict or None
            A dict or recursive dict whose key and value are primitive types, which includes
            Integer, String and Boolean.
            Returns `None` if the source does not support reporting latest offset.

        Examples
        --------
        >>> def reportLatestOffset(self):
        ...     return {"partition-1": {"index": 100}, "partition-2": {"index": 200}}
        """
        return None

    def partitions(self, start: dict, end: dict) -> Sequence[InputPartition]:
        """
        Returns a list of InputPartition given the start and end offsets. Each InputPartition
        represents a data split that can be processed by one Spark task. This may be called with
        an empty offset range when start == end, in that case the method should return
        an empty sequence of InputPartition.

        Parameters
        ----------
        start : dict
            The start offset of the microbatch to plan partitioning.
        end : dict
            The end offset of the microbatch to plan partitioning.

        Returns
        -------
        sequence of :class:`InputPartition`\\s
            A sequence of partitions for this data source. Each partition value
            must be an instance of `InputPartition` or a subclass of it.
        """
        raise PySparkNotImplementedError(
            errorClass="NOT_IMPLEMENTED",
            messageParameters={"feature": "partitions"},
        )

    @abstractmethod
    def read(self, partition: InputPartition) -> Union[Iterator[Tuple], Iterator["RecordBatch"]]:
        """
        Generates data for a given partition and returns an iterator of tuples or rows.

        This method is invoked once per partition to read the data. Implementing
        this method is required for stream reader. You can initialize any
        non-serializable resources required for reading data from the data source
        within this method.

        Notes
        -----
        This method is static and stateless. You shouldn't access mutable class member
        or keep in memory state between different invocations of read().

        Parameters
        ----------
        partition : :class:`InputPartition`
            The partition to read. It must be one of the partition values returned by
            :meth:`DataSourceStreamReader.partitions`.

        Returns
        -------
        iterator of tuples or PyArrow's `RecordBatch`
            An iterator of tuples or rows. Each tuple or row will be converted to a row
            in the final DataFrame.
            It can also return an iterator of PyArrow's `RecordBatch` if the data source
            supports it.
        """
        raise PySparkNotImplementedError(
            errorClass="NOT_IMPLEMENTED",
            messageParameters={"feature": "read"},
        )

    def commit(self, end: dict) -> None:
        """
        Informs the source that Spark has completed processing all data for offsets less than or
        equal to `end` and will only request offsets greater than `end` in the future.

        Parameters
        ----------
        end : dict
            The latest offset that the streaming query has processed for this source.
        """
        ...

    def stop(self) -> None:
        """
        Stop this source and free any resources it has allocated.
        Invoked when the streaming query terminated.
        """
        ...


class SimpleDataSourceStreamReader(ABC):
    """
    A base class for simplified streaming data source readers.
    Compared to :class:`DataSourceStreamReader`, :class:`SimpleDataSourceStreamReader` doesn't
    require planning data partition. Also, the read api of :class:`SimpleDataSourceStreamReader`
    allows reading data and planning the latest offset at the same time.

    Because  :class:`SimpleDataSourceStreamReader` read records in Spark driver node to determine
    end offset of each batch without partitioning, it is only supposed to be used in
    lightweight use cases where input rate and batch size is small.
    Use :class:`DataSourceStreamReader` when read throughput is high and can't be handled
    by a single process.

    .. versionadded:: 4.0.0
    """

    def initialOffset(self) -> dict:
        """
        Return the initial offset of the streaming data source.
        A new streaming query starts reading data from the initial offset.
        If Spark is restarting an existing query, it will restart from the check-pointed offset
        rather than the initial one.

        Returns
        -------
        dict
            A dict or recursive dict whose key and value are primitive types, which includes
            Integer, String and Boolean.

        Examples
        --------
        >>> def initialOffset(self):
        ...     return {"parititon-1": {"index": 3, "closed": True}, "partition-2": {"index": 5}}
        """
        raise PySparkNotImplementedError(
            errorClass="NOT_IMPLEMENTED",
            messageParameters={"feature": "initialOffset"},
        )

    def read(self, start: dict) -> Tuple[Iterator[Tuple], dict]:
        """
        Read all available data from start offset and return the offset that next read attempt
        starts from.

        Parameters
        ----------
        start : dict
            The start offset to start reading from.

        Returns
        -------
        A :class:`Tuple` of an iterator of :class:`Tuple` and a dict\\s
            The iterator contains all the available records after start offset.
            The dict is the end offset of this read attempt and the start of next read attempt.
        """
        raise PySparkNotImplementedError(
            errorClass="NOT_IMPLEMENTED",
            messageParameters={"feature": "read"},
        )

    def readBetweenOffsets(self, start: dict, end: dict) -> Iterator[Tuple]:
        """
        Read all available data from specific start offset and end offset.
        This is invoked during failure recovery to re-read a batch deterministically.

        Parameters
        ----------
        start : dict
            The start offset to start reading from.

        end : dict
            The offset where the reading stop.

        Returns
        -------
        iterator of :class:`Tuple`\\s
            All the records between start offset and end offset.
        """
        raise PySparkNotImplementedError(
            errorClass="NOT_IMPLEMENTED",
            messageParameters={"feature": "readBetweenOffsets"},
        )

    def commit(self, end: dict) -> None:
        """
        Informs the source that Spark has completed processing all data for offsets less than or
        equal to `end` and will only request offsets greater than `end` in the future.

        Parameters
        ----------
        end : dict
            The latest offset that the streaming query has processed for this source.
        """
        ...


class DataSourceLookupReader(ABC):
    """
    A base class for data source lookup readers. A lookup reader serves lookup joins: for each
    batch of stream rows, Spark sends the join keys to it and joins the rows that it returns.

    Spark plans the lookup on the driver with :meth:`pushFilters`,
    :meth:`selectLookupPredicates`, :meth:`pruneColumns` (only if overridden),
    :meth:`description`, :meth:`supportedCustomMetrics` and :meth:`maxParameterRowsPerRequest`,
    in that order. It then
    pickles the reader and, on the executors, calls :meth:`lookup` and :meth:`close` on a copy
    of it per input partition. So the reader must stay picklable, and changes that the planning
    methods make to `self` are visible to :meth:`lookup`. Create connections and other
    resources lazily, in the first :meth:`lookup` call, not in `__init__` or in a planning
    method.

    For each parameter row, :meth:`lookup` must return every stored row that passes the filters
    that :meth:`pushFilters` reports as pushed and satisfies all selected predicates under Spark
    semantics, with no cap on the number of rows. Spark cannot recover a missing row. Spark
    evaluates every selected predicate and every lookup-side filter again on each returned row
    and drops the rows that fail them, so extra rows are harmless.

    The result of a lookup must depend only on its parameter row: Spark may reuse it for an equal
    parameter row, and may send a request again when it retries a task. Any exception that the
    reader raises fails the task; a failure is never taken as a miss.

    .. versionadded:: 4.5.0

    Examples
    --------
    A lookup reader over a dictionary, keyed by the `id` column:

    >>> class DictLookupReader(DataSourceLookupReader):
    ...     def __init__(self, rows):
    ...         self.rows = rows  # {id: (id, name)}
    ...
    ...     def selectLookupPredicates(self, candidates):
    ...         return [c for c in candidates
    ...                 if isinstance(c, EqualTo) and c.attribute == ("id",)][:1]
    ...
    ...     def lookup(self, parameters):
    ...         for ordinal, (key,) in enumerate(parameters):
    ...             if key in self.rows:
    ...                 yield ordinal, self.rows[key]
    """

    def pushFilters(self, filters: List["Filter"]) -> Iterable["Filter"]:
        """
        Called with the filters on lookup-side columns that Spark can translate, such as
        `t.tier >= 2`, before :meth:`selectLookupPredicates`.

        The list of filters should be interpreted as the AND of the elements. The filters are
        the same classes that :meth:`DataSourceReader.pushFilters` receives. Spark calls this
        method only when `spark.sql.python.filterPushdown.enabled` is true, and fails the query
        if the reader overrides it while the configuration is false.

        By default, it returns all filters, indicating that no filters are pushed down.

        Unlike a batch read, Spark evaluates every lookup-side filter again on the returned
        rows, also the filters that this method reports as pushed. A pushed filter only lets the
        reader omit the rows that fail it.

        Parameters
        ----------
        filters : list of :class:`Filter`\\s

        Returns
        -------
        iterable of :class:`Filter`\\s
            Filters that the reader does not apply. Every returned filter must be one of the
            input filters by reference.

        Side effects
        ------------
        This method is allowed to modify `self`. The object must remain picklable.
        Modifications to `self` are visible to the :meth:`lookup` method.
        """
        return filters

    @abstractmethod
    def selectLookupPredicates(self, candidates: List["Filter"]) -> List["Filter"]:
        """
        Selects the candidate predicates that this reader serves as one lookup access path.

        Each candidate is an :class:`EqualTo`, :class:`EqualNullSafe`, :class:`GreaterThan`,
        :class:`GreaterThanOrEqual`, :class:`LessThan` or :class:`LessThanOrEqual` filter whose
        `attribute` is a top-level column of the lookup side, such as `("id",)`, and whose
        `value` is a :class:`LookupParameter`. The list is never empty. When the query writes
        the lookup column on the right, Spark flips the operator, so `s.ts < t.event_time`
        arrives as `GreaterThan(("event_time",), LookupParameter(...))`.

        Spark offers `=` and `<=>` only on columns of an integral type, BOOLEAN, DECIMAL, DATE,
        TIMESTAMP, TIMESTAMP_NTZ, BINARY, or a STRING or VARCHAR whose collation compares bytes.
        It offers `<`, `<=`, `>` and `>=` only on columns of an integral type, DECIMAL, DATE,
        TIMESTAMP or TIMESTAMP_NTZ. It never offers a predicate on FLOAT, DOUBLE, CHAR or a
        complex type. It also offers an equality of a column with a constant from a filter, such
        as the constant tenant of a composite key, whether or not :meth:`pushFilters` accepted
        it.

        Selecting a range predicate whose value reads a stream column makes every request hold
        exactly one parameter row, and turns off Spark's lookup cache for that join. Leave such
        a range unselected when the equality predicates alone serve the lookup well; Spark still
        applies it to the returned rows.

        Spark calls this method at most once per planning pass, after :meth:`pushFilters`. It
        may also plan when a streaming query starts and discard the result.

        Parameters
        ----------
        candidates : list of :class:`Filter`\\s
            The candidate predicates, each with a :class:`LookupParameter` value.

        Returns
        -------
        list of :class:`Filter`\\s
            The selected candidates, in the order of the fields of a parameter row: field `i` of
            every parameter row that :meth:`lookup` receives is the value for the `i`-th returned
            predicate. Every returned predicate must be one of the candidates by reference, with
            no duplicates. An empty list means that no access path fits, and the query fails.
            Do not select a predicate that the reader cannot evaluate exactly as Spark does.

        Side effects
        ------------
        This method is allowed to modify `self`. The object must remain picklable.
        Modifications to `self` are visible to the :meth:`lookup` method.

        Examples
        --------
        With the candidates `[tenant = ?, event_time >= ?, event_time < ?, region = ?]`, a
        reader that returns `[event_time >= ?, tenant = ?]` receives parameter rows of the form
        `(event_time lower bound, tenant)`. Spark evaluates `event_time < ?` and `region = ?`
        itself on the returned rows.

        >>> def selectLookupPredicates(self, candidates):
        ...     by_column = {c.attribute: c for c in candidates if isinstance(c, EqualTo)}
        ...     if ("tenant",) in by_column and ("user_id",) in by_column:
        ...         return [by_column[("tenant",)], by_column[("user_id",)]]
        ...     return []
        """
        ...

    def pruneColumns(self, requiredSchema: StructType) -> StructType:
        """
        Called with the columns that the query needs from the data source, and returns the
        schema of the rows that :meth:`lookup` returns.

        Spark passes only whole top-level columns, never nested fields. They always include
        the columns that the selected predicates read, because Spark checks those predicates on
        every returned row, and the columns of the filters and of the rest of the join.

        The returned schema is the read schema:

        - It lists only top-level columns of the data source schema, each at most once, with
          the same name and data type, in any order.
        - It must include every column of ``requiredSchema``. It may include more.
        - A field may be declared NOT NULL where the data source schema allows nulls, at any
          nested level. Returned values must then never be null there.

        :meth:`lookup` then returns rows of this schema, in its order.

        Spark calls this method only if the class overrides it. If it does not, Spark does
        not prune, and :meth:`lookup` returns rows of the whole data source schema.

        .. versionadded:: 4.5.0

        Parameters
        ----------
        requiredSchema : :class:`StructType`
            The top-level columns that the query needs, with the data source's types.

        Returns
        -------
        :class:`StructType`
            The read schema.

        Side effects
        ------------
        This method may modify ``self``, for example to remember the columns for
        :meth:`lookup`. The object must remain picklable.

        Notes
        -----
        This method runs on the driver, at most once per planning pass, after
        :meth:`selectLookupPredicates`.

        Spark enforces the rules of the read schema: a column that is not in the data source
        schema, or that has another type, fails the query with
        ``DATA_SOURCE_INVALID_EXTERNAL_LOOKUP.UNKNOWN_SCAN_FIELD``; a column listed twice with
        ``DUPLICATE_SCAN_FIELD``; a required column that is missing with
        ``MISSING_SCAN_FIELD``. A null in a field declared NOT NULL fails the task with
        ``NULL_IN_NOT_NULL_FIELD``.

        Examples
        --------
        Read exactly the required columns:

        >>> def pruneColumns(self, requiredSchema):
        ...     self.columns = requiredSchema.fieldNames()
        ...     return requiredSchema
        """
        raise PySparkNotImplementedError(
            errorClass="NOT_IMPLEMENTED",
            messageParameters={"feature": "pruneColumns"},
        )

    def description(self) -> str:
        """
        Returns a short description of the lookups, shown in the query plan.

        It may include the filters that the data source serves or the values of important
        options, such as a table name. It does not need to include the read schema, which
        Spark already shows. By default, it returns the class name.

        .. versionadded:: 4.5.0

        Returns
        -------
        str
            The description.

        Notes
        -----
        This method runs on the driver, once per planning pass, after :meth:`pruneColumns`.
        Spark redacts the description with ``spark.sql.redaction.string.regex``, but do not put
        secrets in it.

        Examples
        --------
        >>> def description(self):
        ...     return f"MyStore(table={self.table}, region={self.region})"
        """
        return type(self).__name__

    def supportedCustomMetrics(self) -> Dict[str, str]:
        """
        Returns the custom metrics that the lookups report, as a mapping from metric name to
        description.

        Spark shows each metric on the lookup join in the SQL UI, as the sum of the values
        that the tasks report. By default, there are none.

        .. versionadded:: 4.5.0

        Returns
        -------
        dict
            Metric names (str) mapped to their descriptions (str).

        Notes
        -----
        This method runs on the driver, once per planning pass. Spark also shows its own
        lookup metrics (requests, parameter rows, cache hits, lookup time) and the bytes sent
        to and received from Python.

        Examples
        --------
        >>> def supportedCustomMetrics(self):
        ...     return {"backendCalls": "number of backend calls"}
        """
        return {}

    def maxParameterRowsPerRequest(self) -> int:
        """
        Returns the maximum number of parameter rows that one :meth:`lookup` call receives.

        Spark never sends more parameter rows in one request. Spark also caps a request at 1000
        parameter rows, and by limits of its own, such as the size of a request in bytes. The
        reader must return complete results for a request of that size, with no cap on the
        number of result rows.

        By default, it returns 1000, Spark's own cap, so Spark never splits a request for the
        reader.

        .. warning::
            If your backend limits the number of values in one call (for example, the number of
            `?` markers in a SQL statement, or the keys of one multi-get), override this method
            and return a number that fits, counting every selected predicate. A request with
            more values than the backend accepts fails the task.

        Returns
        -------
        int
            A positive number of parameter rows.
        """
        return 1000

    @abstractmethod
    def lookup(self, parameters: List[Tuple]) -> Iterator[Tuple[int, Union[Tuple, Row]]]:
        """
        Looks up the stored rows that match each of the given parameter rows.

        Spark calls this method on an executor once per request, in order, on the copy of the
        reader that it unpickled for the input partition. Calls never overlap.

        Parameters
        ----------
        parameters : list of tuples
            Between 1 and :meth:`maxParameterRowsPerRequest` parameter rows. Field `i` of each
            tuple is the value for the `i`-th predicate that :meth:`selectLookupPredicates`
            returned. No two tuples are equal. Only the fields of `<=>` predicates can be
            `None`; a `None` there matches a stored NULL.

        Returns
        -------
        iterator of (int, tuple or :class:`Row`) pairs
            One `(ordinal, row)` pair per result row, in any order. `ordinal` is the position of
            the matched parameter row in `parameters`. `row` is a tuple in the order of the
            read schema, or a :class:`Row`, as :meth:`DataSourceReader.read` yields. An ordinal
            may repeat, for several matching rows; an ordinal that does not appear is a miss. A
            stored row that matches several parameter rows is returned once per ordinal.

        Notes
        -----
        Every returned row must carry the stored values of the columns that the selected
        predicates read. Do not keep `parameters` after the generator ends. Spark may stop
        reading the result early, for example when a semi join has decided every stream row.
        It then closes the generator, so `try`/`finally` and `with` blocks run.

        Examples
        --------
        >>> def lookup(self, parameters):
        ...     for ordinal, (user_id,) in enumerate(parameters):
        ...         for row in self.backend.get(user_id):
        ...             yield ordinal, row
        """
        ...

    def close(self) -> None:
        """
        Releases the resources of this reader, such as connections.

        Spark calls this method on an executor once on each copy of the reader, after its last
        :meth:`lookup` call, when the task ends normally. When the task is killed, Spark may end
        the Python worker without calling it, so do not rely on it for correctness.
        """
        ...


class DataSourceArrowLookupReader(DataSourceLookupReader):
    """
    A base class for data source lookup readers that exchange data as PyArrow `RecordBatch`
    objects.

    Unlike :class:`DataSourceLookupReader`, whose :meth:`lookup` takes and yields Python tuples,
    this class takes the parameter rows as one `RecordBatch` and yields its results as
    `RecordBatch` objects. It can offer better performance when the backend works with Arrow.
    Planning, and the rules for the results, are the same as for
    :class:`DataSourceLookupReader`.

    .. versionadded:: 4.5.0
    """

    @abstractmethod
    def lookup(self, parameters: "RecordBatch") -> Iterator["RecordBatch"]:
        """
        Looks up the stored rows that match each of the given parameter rows.

        Parameters
        ----------
        parameters : :class:`RecordBatch`
            Between 1 and :meth:`maxParameterRowsPerRequest` parameter rows, with one column per
            selected predicate, named `param_0`, `param_1`, and so on. Row `i` has ordinal `i`.

        Returns
        -------
        iterator of :class:`RecordBatch`\\es
            The result rows. Column 0 is the ordinal of the matched parameter row, of any
            integer type, with no nulls. The other columns match the read schema by name and
            type, as the batches of :meth:`DataSourceReader.read` must.
        """
        ...


class DataSourceWriter(ABC):
    """
    A base class for data source writers. Data source writers are responsible for saving
    the data to the data source.

    .. versionadded:: 4.0.0
    """

    @abstractmethod
    def write(self, iterator: Iterator[Row]) -> "WriterCommitMessage":
        """
        Writes data into the data source.

        This method is called once on each executor to write data to the data source.
        It accepts an iterator of input data and returns a single row representing a
        commit message, or None if there is no commit message.

        The driver collects commit messages, if any, from all executors and passes them
        to the :class:`DataSourceWriter.commit` method if all tasks run successfully. If any
        task fails, the :class:`DataSourceWriter.abort` method will be called with the
        collected commit messages.

        Parameters
        ----------
        iterator : iterator of :class:`Row`\\s
            An iterator of input data.

        Returns
        -------
        :class:`WriterCommitMessage`
            a serializable commit message
        """
        ...

    def commit(self, messages: List[Optional["WriterCommitMessage"]]) -> None:
        """
        Commits this writing job with a list of commit messages.

        This method is invoked on the driver when all tasks run successfully. The
        commit messages are collected from the :meth:`DataSourceWriter.write` method call
        from each task, and are passed to this method. The implementation should use the
        commit messages to commit the writing job to the data source.

        Parameters
        ----------
        messages : list of :class:`WriterCommitMessage`\\s
            A list of commit messages. If a write task fails, the commit message will be `None`.
        """
        ...

    def abort(self, messages: List[Optional["WriterCommitMessage"]]) -> None:
        """
        Aborts this writing job due to task failures.

        This method is invoked on the driver when one or more tasks failed. The commit
        messages are collected from the :meth:`DataSourceWriter.write` method call from
        each task, and are passed to this method. The implementation should use the
        commit messages to abort the writing job to the data source.

        Parameters
        ----------
        messages : list of :class:`WriterCommitMessage`\\s
            A list of commit messages. If a write task fails, the commit message will be `None`.
        """
        ...


class DataSourceArrowWriter(DataSourceWriter):
    """
    A base class for data source writers that process data using PyArrow's `RecordBatch`.

    Unlike :class:`DataSourceWriter`, which works with an iterator of Spark Rows, this class
    is optimized for using the Arrow format when writing data. It can offer better performance
    when interfacing with systems or libraries that natively support Arrow.

    .. versionadded:: 4.0.0
    """

    @abstractmethod
    def write(self, iterator: Iterator["RecordBatch"]) -> "WriterCommitMessage":
        """
        Writes an iterator of PyArrow `RecordBatch` objects to the sink.

        This method is called once on each executor to write data to the data source.
        It accepts an iterator of PyArrow `RecordBatch`\\s and returns a single row
        representing a commit message, or None if there is no commit message.

        The driver collects commit messages, if any, from all executors and passes them
        to the :class:`DataSourceWriter.commit` method if all tasks run successfully. If any
        task fails, the :class:`DataSourceWriter.abort` method will be called with the
        collected commit messages.

        Parameters
        ----------
        iterator : iterator of :class:`RecordBatch`\\s
            An iterator of PyArrow `RecordBatch` objects representing the input data.

        Returns
        -------
        :class:`WriterCommitMessage`
            a serializable commit message

        Examples
        --------
        >>> from dataclasses import dataclass
        >>> @dataclass
        ... class MyCommitMessage(WriterCommitMessage):
        ...     num_rows: int
        ...
        >>> def write(self, iterator: Iterator["RecordBatch"]) -> "WriterCommitMessage":
        ...     total_rows = 0
        ...     for batch in iterator:
        ...         total_rows += len(batch)
        ...     return MyCommitMessage(num_rows=total_rows)
        """
        ...


class DataSourceStreamWriter(ABC):
    """
    A base class for data stream writers. Data stream writers are responsible for writing
    the data to the streaming sink.

    .. versionadded:: 4.0.0
    """

    @abstractmethod
    def write(self, iterator: Iterator[Row]) -> "WriterCommitMessage":
        """
        Writes data into the streaming sink.

        This method is called on executors to write data to the streaming data sink in
        each microbatch. It accepts an iterator of input data and returns a single row
        representing a commit message, or None if there is no commit message.

        The driver collects commit messages, if any, from all executors and passes them
        to the ``commit`` method if all tasks run successfully. If any task fails, the
        ``abort`` method will be called with the collected commit messages.

        Parameters
        ----------
        iterator : Iterator[Row]
            An iterator of input data.

        Returns
        -------
        WriterCommitMessage : a serializable commit message
        """
        ...

    def commit(self, messages: List[Optional["WriterCommitMessage"]], batchId: int) -> None:
        """
        Commits this microbatch with a list of commit messages.

        This method is invoked on the driver when all tasks run successfully. The
        commit messages are collected from the ``write`` method call from each task,
        and are passed to this method. The implementation should use the commit messages
        to commit the microbatch in the streaming sink.

        Parameters
        ----------
        messages : list of :class:`WriterCommitMessage`\\s
            A list of commit messages. If a write task fails, the commit message will be `None`.
        batchId: int
            An integer that uniquely identifies a batch of data being written.
            The integer increase by 1 with each microbatch processed.
        """
        ...

    def abort(self, messages: List[Optional["WriterCommitMessage"]], batchId: int) -> None:
        """
        Aborts this microbatch due to task failures.

        This method is invoked on the driver when one or more tasks failed. The commit
        messages are collected from the ``write`` method call from each task, and are
        passed to this method. The implementation should use the commit messages to
        abort the microbatch in the streaming sink.

        Parameters
        ----------
        messages : list of :class:`WriterCommitMessage`\\s
            A list of commit messages. If a write task fails, the commit message will be `None`.
        batchId: int
            An integer that uniquely identifies a batch of data being written.
            The integer increase by 1 with each microbatch processed.
        """
        ...


class DataSourceStreamArrowWriter(DataSourceStreamWriter):
    """
    A base class for data stream writers that process data using PyArrow's `RecordBatch`.

    Unlike :class:`DataSourceStreamWriter`, which works with an iterator of Spark Rows, this class
    is optimized for using the Arrow format when writing streaming data. It can offer better
    performance when interfacing with systems or libraries that natively support Arrow for
    streaming use cases.

    .. versionadded:: 4.1.0
    """

    @abstractmethod
    def write(self, iterator: Iterator["RecordBatch"]) -> "WriterCommitMessage":
        """
        Writes an iterator of PyArrow `RecordBatch` objects to the streaming sink.

        This method is called on executors to write data to the streaming data sink in
        each microbatch. It accepts an iterator of PyArrow `RecordBatch` objects and
        returns a single row representing a commit message, or None if there is no commit message.

        The driver collects commit messages, if any, from all executors and passes them
        to the :class:`DataSourceStreamArrowWriter.commit` method if all tasks run
        successfully. If any task fails, the :class:`DataSourceStreamArrowWriter.abort` method
        will be called with the collected commit messages.

        Parameters
        ----------
        iterator : iterator of :class:`RecordBatch`\\s
            An iterator of PyArrow `RecordBatch` objects representing the input data.

        Returns
        -------
        :class:`WriterCommitMessage`
            a serializable commit message

        Examples
        --------
        >>> from dataclasses import dataclass
        >>> @dataclass
        ... class MyCommitMessage(WriterCommitMessage):
        ...     num_rows: int
        ...     batch_id: int
        ...
        >>> def write(self, iterator: Iterator["RecordBatch"]) -> "WriterCommitMessage":
        ...     total_rows = 0
        ...     for batch in iterator:
        ...         total_rows += len(batch)
        ...     return MyCommitMessage(num_rows=total_rows, batch_id=self.current_batch_id)
        """
        ...


class WriterCommitMessage:
    """
    A commit message returned by the :meth:`DataSourceWriter.write` and will be
    sent back to the driver side as input parameter of :meth:`DataSourceWriter.commit`
    or :meth:`DataSourceWriter.abort` method.

    .. versionadded:: 4.0.0

    Notes
    -----
    This class must be picklable.
    """

    ...


class DataSourceRegistration:
    """
    Wrapper for data source registration. This instance can be accessed by
    :attr:`spark.dataSource`.

    .. versionadded:: 4.0.0
    """

    def __init__(self, sparkSession: "SparkSession"):
        self.sparkSession = sparkSession

    def register(
        self,
        dataSource: Type["DataSource"],
    ) -> None:
        """Register a Python user-defined data source.

        Parameters
        ----------
        dataSource : type
            The data source class to be registered. It should be a subclass of DataSource.
        """
        from pyspark.sql.udf import _wrap_function

        name = dataSource.name()
        sc = self.sparkSession.sparkContext
        # Serialize the data source class.
        wrapped = _wrap_function(sc, dataSource)
        assert sc._jvm is not None
        jvm = sc._jvm
        ds = getattr(
            jvm, "org.apache.spark.sql.execution.datasources.v2.python.UserDefinedPythonDataSource"
        )(wrapped)
        self.sparkSession._jsparkSession.dataSource().registerPython(name, ds)


class CaseInsensitiveDict(UserDict):
    """
    A case-insensitive map of string keys to values.

    This is used by Python data source options to ensure consistent case insensitivity.
    """

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__()
        self.update(*args, **kwargs)

    def __setitem__(self, key: str, value: Any) -> None:
        super().__setitem__(key.lower(), value)

    def __getitem__(self, key: str) -> Any:
        return super().__getitem__(key.lower())

    def __delitem__(self, key: str) -> None:
        super().__delitem__(key.lower())

    def __contains__(self, key: object) -> bool:
        if isinstance(key, str):
            return super().__contains__(key.lower())
        return False

    def update(self, *args: Any, **kwargs: Any) -> None:
        for k, v in dict(*args, **kwargs).items():
            self[k] = v

    def copy(self) -> "CaseInsensitiveDict":
        return type(self)(self)
