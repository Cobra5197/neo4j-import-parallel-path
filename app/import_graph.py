# -*- coding: utf-8 -*-

import json
import os
import sys
import duckdb
import itertools
import time
from concurrent.futures import ProcessPoolExecutor
from multiprocessing import Manager
from pathlib import Path
from queue import Empty
from neo4j import GraphDatabase
from dotenv import load_dotenv


load_dotenv()

NEO4J_URI = os.getenv("NEO4J_URI")
NEO4J_USERNAME = os.getenv("NEO4J_USERNAME")
NEO4J_PASSWORD = os.getenv("NEO4J_PASSWORD")
NEO4J_DATABASE = os.getenv("NEO4J_DATABASE")

# Separator used between the partition values of a path, both in the
# ``export_part`` DuckDB column and in the ``id`` of the ``Partition`` nodes
# (e.g. "0-3-1-5").
PARTITION_SEPARATOR = "-"


def partitions_conflict(
    partition_1: list[str],
    partition_2: list[str],
    nodes_disjoint: bool
) -> bool:
    """Return whether two path partitions may lock the same nodes.

    Args:
        partition_1: Partition values of the first path partition, one value
            per path position.
        partition_2: Partition values of the second path partition.
        nodes_disjoint: True when each path position holds a different node
            set (e.g. Person/Contract/Vehicle/Address). Two partitions then
            conflict only when they have the same value at the same position.
            Otherwise (e.g. Person/Person/Person/Person), they conflict as
            soon as they share any value, whatever its position.

    Returns:
        True when the two partitions must not be imported in parallel.
    """
    if nodes_disjoint:
        return any(
            value_1 == value_2
            for value_1, value_2 in zip(partition_1, partition_2)
        )

    return not set(partition_1).isdisjoint(partition_2)


def ensure_partition_database(driver, database: str) -> None:
    """Create the database hosting the partition conflict graph if needed.

    Keeping the conflict graph in its own database avoids mixing technical
    ``Partition`` nodes with the imported data.

    Args:
        driver: Neo4j driver.
        database: Name of the database hosting the conflict graph.
    """
    with driver.session(database="system") as session:
        session.run(
            f"CREATE DATABASE `{database}` IF NOT EXISTS WAIT"
        ).consume()


def partition_graph_ready(
    session,
    partition_count: int,
    dimensions: int
) -> bool:
    """Return whether the conflict graph for ``(p, x)`` exists and is colored.

    Args:
        session: Neo4j session on the partition database.
        partition_count: Number of partitions per dimension (number of CPUs).
        dimensions: Number of nodes in the imported paths.
    """
    record = session.run(
        """
        MATCH (n:Partition {p: $p, dimensions: $x})
        RETURN count(n) AS total,
            count(CASE
                WHEN n.batch_disjoint IS NOT NULL
                    AND n.batch_not_disjoint IS NOT NULL
                THEN 1
            END) AS colored
        """,
        p=partition_count,
        x=dimensions,
    ).single()

    return (
        record["total"]
        == record["colored"]
        == partition_count ** dimensions
    )


def build_partition_graph(
    driver,
    database: str,
    partition_count: int,
    dimensions: int,
    force: bool = False
) -> None:
    """Create the partition conflict graph and color it with K-1 coloring.

    One ``Partition`` node is created for each of the
    ``partition_count ** dimensions`` combinations of partition values. Two
    kinds of conflict relationships are then created between partitions:

    - ``SHARES_PARTITION_NOT_DISJOINT`` when two partitions share at least one
      value. Used when every path position holds the same node set.
    - ``SHARES_PARTITION_DISJOINT`` when two partitions have the same value at
      the same position. Used when each path position holds a different node
      set.

    Finally, the GDS K-1 coloring algorithm is run on each conflict graph.
    Adjacent partitions receive different colors, so all the partitions
    sharing the same color can be imported in parallel.

    Each graph is identified by its ``p`` and ``dimensions`` properties, so
    graphs built for different parameters coexist in the same database. The
    graph is reused when it already exists for the same parameters, unless
    ``force`` is set.

    Args:
        driver: Neo4j driver.
        database: Database hosting the conflict graph.
        partition_count: Number of partitions per dimension (number of CPUs).
        dimensions: Number of nodes in the imported paths.
        force: Rebuild and recolor the graph even if it already exists.
    """
    node_count = partition_count ** dimensions

    with driver.session(database=database) as session:
        if not force and partition_graph_ready(
            session,
            partition_count,
            dimensions,
        ):
            print(
                f"--- Reuse partition graph: p={partition_count}, "
                f"x={dimensions} ({node_count} partitions) ---",
                flush=True,
            )
            return

        print(
            f"--- Build partition graph: p={partition_count}, "
            f"x={dimensions} ({node_count} partitions, "
            f"{node_count * (node_count - 1) // 2} pairs to evaluate) ---",
            flush=True,
        )

        # Deleting the relationships first, in batches, then the nodes is
        # faster than DETACH DELETE, which removes all the relationships of a
        # node batch in the same transaction.
        session.run(
            """
            MATCH (:Partition {p: $p, dimensions: $x})-[r]->()
            CALL (r) {
                DELETE r
            } IN TRANSACTIONS OF 50000 ROWS
            """,
            p=partition_count,
            x=dimensions,
        ).consume()

        session.run(
            """
            MATCH (n:Partition {p: $p, dimensions: $x})
            CALL (n) {
                DELETE n
            } IN TRANSACTIONS OF 10000 ROWS
            """,
            p=partition_count,
            x=dimensions,
        ).consume()

        # One node per combination: the index i is written in base p with x
        # digits, each digit being the partition value of one path position.
        # The nodes are created in batches so that large values of p^x do not
        # build a single huge transaction.
        session.run(
            """
            CYPHER 25
            WITH $p AS p, $x AS x
            UNWIND range(0, toInteger(p ^ x) - 1) AS i
            CALL (p, x, i) {
                WITH [
                    k IN range(x - 1, 0, -1) |
                    toString(toInteger(i / (p ^ k)) % p)
                ] AS combination
                CREATE (:Partition {
                    id: string.join(combination, $separator),
                    p: p,
                    dimensions: x,
                    values: combination
                })
            } IN TRANSACTIONS OF 10000 ROWS
            """,
            p=partition_count,
            x=dimensions,
            separator=PARTITION_SEPARATOR,
        ).consume()

        # Each unordered pair is evaluated only once (n1 < n2), so CREATE
        # can be used instead of MERGE.
        session.run(
            """
            MATCH (n1:Partition {p: $p, dimensions: $x}),
                (n2:Partition {p: $p, dimensions: $x})
            WHERE n1 < n2
                // True when both lists contain at least one common value.
                AND any(value IN n1.values WHERE value IN n2.values)
            CALL (n1, n2) {
                CREATE (n1)-[:SHARES_PARTITION_NOT_DISJOINT]->(n2)
            } IN TRANSACTIONS OF 50000 ROWS
            """,
            p=partition_count,
            x=dimensions,
        ).consume()

        session.run(
            """
            MATCH (n1:Partition {p: $p, dimensions: $x}),
                (n2:Partition {p: $p, dimensions: $x})
            WHERE n1 < n2
                // True when both lists have the same value at the same
                // position.
                AND any(
                    position IN range(0, size(n1.values) - 1)
                    WHERE n1.values[position] = n2.values[position]
                )
            CALL (n1, n2) {
                CREATE (n1)-[:SHARES_PARTITION_DISJOINT]->(n2)
            } IN TRANSACTIONS OF 50000 ROWS
            """,
            p=partition_count,
            x=dimensions,
        ).consume()

        run_k1coloring(session, partition_count, dimensions)


def run_k1coloring(
    session,
    partition_count: int,
    dimensions: int
) -> None:
    """Project the conflict graphs into GDS and write both K-1 colorings.

    Each conflict relationship type of the ``(p, x)`` graph is projected on
    its own, with the parallel runtime, as undirected relationships because a
    conflict is symmetric. K-1 coloring then writes ``batch_disjoint`` and
    ``batch_not_disjoint``.

    Partitions without any conflict are not projected: they receive color 0,
    which is safe since they conflict with no other partition. When the graph
    has no conflict at all (``p = 1``), the projection is skipped.

    Args:
        session: Neo4j session on the partition database.
        partition_count: Number of partitions per dimension (number of CPUs).
        dimensions: Number of nodes in the imported paths.
    """
    has_conflicts = session.run(
        """
        RETURN EXISTS {
            MATCH (:Partition {p: $p, dimensions: $x})-[]->()
        } AS has_conflicts
        """,
        p=partition_count,
        x=dimensions,
    ).single()["has_conflicts"]

    # Without any conflict (p = 1), there is nothing to project: every
    # partition can run in the same batch.
    if has_conflicts:
        results = {}

        # Disjoint node sets: same value at the same position.
        session.run(
            "CALL gds.graph.drop('graph_disjoint', false) "
            "YIELD graphName RETURN graphName"
        ).consume()
        session.run(
            """
            CYPHER runtime=parallel
            MATCH (source:Partition {p: $p, dimensions: $x})
                -[:SHARES_PARTITION_DISJOINT]->(target)
            RETURN gds.graph.project(
                'graph_disjoint',
                source,
                target,
                {},
                {undirectedRelationshipTypes: ['*']}
            ) AS graph
            """,
            p=partition_count,
            x=dimensions,
        ).consume()
        results["SHARES_PARTITION_DISJOINT"] = session.run(
            """
            CALL gds.k1coloring.write('graph_disjoint', {
                writeProperty: 'batch_disjoint',
                maxIterations: 100
            })
            YIELD nodeCount, colorCount, ranIterations, didConverge
            RETURN nodeCount, colorCount, ranIterations, didConverge
            """
        ).single()
        session.run(
            "CALL gds.graph.drop('graph_disjoint', false) "
            "YIELD graphName RETURN graphName"
        ).consume()

        # Same node set: any shared value.
        session.run(
            "CALL gds.graph.drop('graph_not_disjoint', false) "
            "YIELD graphName RETURN graphName"
        ).consume()
        session.run(
            """
            CYPHER runtime=parallel
            MATCH (source:Partition {p: $p, dimensions: $x})
                -[:SHARES_PARTITION_NOT_DISJOINT]->(target)
            RETURN gds.graph.project(
                'graph_not_disjoint',
                source,
                target,
                {},
                {undirectedRelationshipTypes: ['*']}
            ) AS graph
            """,
            p=partition_count,
            x=dimensions,
        ).consume()
        results["SHARES_PARTITION_NOT_DISJOINT"] = session.run(
            """
            CALL gds.k1coloring.write('graph_not_disjoint', {
                writeProperty: 'batch_not_disjoint',
                maxIterations: 100
            })
            YIELD nodeCount, colorCount, ranIterations, didConverge
            RETURN nodeCount, colorCount, ranIterations, didConverge
            """
        ).single()
        session.run(
            "CALL gds.graph.drop('graph_not_disjoint', false) "
            "YIELD graphName RETURN graphName"
        ).consume()

        for relationship_type, result in results.items():
            print(
                f"--- K-1 coloring on {relationship_type}: "
                f"{result['nodeCount']} partitions, "
                f"{result['colorCount']} colors, "
                f"{result['ranIterations']} iterations, "
                f"converged: {result['didConverge']} ---",
                flush=True,
            )

            if not result["didConverge"]:
                raise RuntimeError(
                    f"K-1 coloring did not converge on {relationship_type}"
                )
    else:
        print(
            "--- K-1 coloring: no conflict, "
            "all partitions in a single batch ---",
            flush=True,
        )

    # Partitions without any conflict are not projected, so they get no color
    # from K-1 coloring: they can safely join any batch.
    session.run(
        """
        MATCH (n:Partition {p: $p, dimensions: $x})
        SET n.batch_disjoint = coalesce(n.batch_disjoint, 0),
            n.batch_not_disjoint = coalesce(n.batch_not_disjoint, 0)
        """,
        p=partition_count,
        x=dimensions,
    ).consume()


def k1coloring_batches(
    driver,
    database: str,
    partition_count: int,
    dimensions: int,
    nodes_disjoint: bool
) -> list[list[str]]:
    """Read the parallel batches computed by K-1 coloring.

    Partitions sharing the same color form a batch that can be imported in
    parallel. Each batch is checked again in Python so that a wrong coloring
    can never cause concurrent workers to lock the same nodes.

    Args:
        driver: Neo4j driver.
        database: Database hosting the conflict graph.
        partition_count: Number of partitions per dimension (number of CPUs).
        dimensions: Number of nodes in the imported paths.
        nodes_disjoint: Selects the disjoint or the non-disjoint coloring.

    Returns:
        A list of batches, each containing partition identifiers such as
        ``"0-3-1-5"``.

    Raises:
        RuntimeError: If the K-1 coloring has not been computed for these
            parameters (run the ``coloring`` mode first).
    """
    write_property = (
        "batch_disjoint" if nodes_disjoint else "batch_not_disjoint"
    )

    with driver.session(database=database) as session:
        if not partition_graph_ready(session, partition_count, dimensions):
            raise RuntimeError(
                f"No K-1 coloring for p={partition_count}, x={dimensions} "
                f"in database {database}: run the 'coloring' mode first"
            )

        batches = [
            record["partitions"]
            for record in session.run(
                """
                MATCH (n:Partition {p: $p, dimensions: $x})
                WITH n[$write_property] AS batch, n.id AS partition
                ORDER BY batch, partition
                RETURN batch, collect(partition) AS partitions
                ORDER BY batch
                """,
                write_property=write_property,
                p=partition_count,
                x=dimensions,
            )
        ]

    for batch in batches:
        for partition_1, partition_2 in itertools.combinations(batch, 2):
            if partitions_conflict(
                partition_1.split(PARTITION_SEPARATOR),
                partition_2.split(PARTITION_SEPARATOR),
                nodes_disjoint,
            ):
                raise RuntimeError(
                    "Conflicting partitions in the same batch: "
                    f"{partition_1} / {partition_2}"
                )

    return batches


def init_worker(progress_queue):
    """Initialize a worker process with the shared progress queue.

    This function is called once when each worker process starts. It stores
    the shared queue in a process-level global variable so that worker tasks
    can send progress events to the main process without receiving the queue
    as an argument for every task.

    Args:
        progress_queue: Multiprocessing queue used to send progress events
            from the worker processes to the main process.
    """
    global PROGRESS_QUEUE
    PROGRESS_QUEUE = progress_queue


def prepare_paths(
    csv_file: str,
    duckdb_file: str,
    table: str,
    partition_count: int,
    path_keys: list[str]
) -> None:
    """Load and partition a path CSV file into a DuckDB table.

    Each row describes one path whose node primary keys are listed in
    ``path_keys`` (one column per path position). The keys are converted to
    strings, and each node is assigned to a partition by hashing its primary
    key. A given node therefore always belongs to the same partition,
    whatever its position in the path.

    The partition values of the path positions are combined into an
    ``export_part`` value such as ``"0-3-1-5"``, which matches the ``id`` of a
    ``Partition`` node of the conflict graph. Up to
    ``partition_count ** len(path_keys)`` combinations can exist.

    The table is ordered by ``export_part`` so that rows belonging to the same
    partition are stored close together. This ordering allows DuckDB to skip
    unrelated row groups more efficiently when workers filter the table by
    partition, reducing the amount of data scanned during parallel imports.

    Args:
        csv_file: Path to the source CSV file.
        duckdb_file: Path to the DuckDB database file.
        table: Name of the DuckDB table to create or replace.
        partition_count: Number of partitions per path position.
        path_keys: Names of the node primary-key columns, in path order.
    """
    casts = ", ".join(
        f"CAST({key} AS VARCHAR) AS {key}"
        for key in path_keys
    )
    export_part = f" || '{PARTITION_SEPARATOR}' || ".join(
        f"CAST(HASH({key}) % {partition_count} AS VARCHAR)"
        for key in path_keys
    )

    with duckdb.connect(duckdb_file) as connection:
        connection.execute(
            f"""
            CREATE OR REPLACE TABLE {table} AS
            WITH csv AS (
                SELECT * REPLACE({casts})
                FROM read_csv_auto(?, header=true)
            )
            SELECT *, {export_part} AS export_part
            FROM csv

            -- Group paths from the same partition together so DuckDB can
            -- reduce the amount of data scanned by partition queries.
            ORDER BY export_part
            """,
            [csv_file],
        )


def partition_rows_count(duckdb_file: str, table: str) -> dict[str, int]:
    """Count the number of rows in each export partition.

    The DuckDB database is opened in read-only mode because this function only
    retrieves partition statistics. The resulting counts are used to calculate
    the global import progress and the progress of each individual partition.

    Args:
        duckdb_file: Path to the DuckDB database file.
        table: Name of the table containing the ``export_part`` column.

    Returns:
        A dictionary mapping each export partition identifier to its number
        of rows.
    """
    with duckdb.connect(duckdb_file, read_only=True) as connection:
        rows = connection.execute(
            f"""
            SELECT export_part, COUNT(*)
            FROM {table}
            GROUP BY export_part
            """
        ).fetchall()

    return {
        str(partition): int(count)
        for partition, count in rows
    }


def open_driver():
    """Create and validate a Neo4j driver.

    The connection settings are read from the global Neo4j environment
    variables. The driver automatically retries transient transaction failures
    for up to 30 seconds. Server notifications (e.g. unknown labels before the
    first import) are disabled to keep the progress output readable.

    Connectivity is verified immediately so that connection or authentication
    problems are detected before the import begins.

    Returns:
        A connected and verified Neo4j driver.
    """
    driver = GraphDatabase.driver(
        NEO4J_URI,
        auth=(NEO4J_USERNAME, NEO4J_PASSWORD),
        max_transaction_retry_time=30,
        notifications_min_severity="OFF",
    )

    driver.verify_connectivity()

    return driver


def read_dataset(connection, query, parameters):
    """Read query results from DuckDB as a stream of dictionaries.

    Rows are fetched in groups of 10,000 to avoid loading the complete dataset
    into memory. Column names are converted to lowercase so they can be
    referenced consistently in Cypher queries.

    Each returned row is represented as a dictionary mapping column names to
    their corresponding values.

    Args:
        connection: Open DuckDB connection.
        query: SQL query to execute.
        parameters: Parameters passed to the SQL query.

    Yields:
        One dictionary for each row returned by the query.
    """
    cursor = connection.execute(query, parameters)

    columns = [
        column[0].lower()
        for column in cursor.description
    ]

    while True:
        # Limit memory usage by reading only 10,000 rows at a time.
        rows = cursor.fetchmany(10_000)

        if not rows:
            break

        for row in rows:
            yield dict(zip(columns, row))


def make_batches(iterator, batch_size):
    """Group records from an iterator into fixed-size batches.

    Records are consumed lazily, so the complete dataset does not need to be
    stored in memory. The final batch may contain fewer records than
    ``batch_size``.

    Args:
        iterator: Iterator providing the records to group.
        batch_size: Maximum number of records in each batch.

    Yields:
        Lists containing at most ``batch_size`` records.
    """
    while True:
        batch = list(itertools.islice(iterator, batch_size))

        if not batch:
            break

        yield batch


def write_batch(tx, query, batch):
    """Execute a Cypher query for one batch of records.

    The batch is passed to Neo4j through the ``rows`` query parameter. The
    result is consumed immediately to ensure that the transaction has completed
    and to return its execution summary.

    Args:
        tx: Active Neo4j transaction.
        query: Cypher query to execute.
        batch: Records to pass through the ``rows`` query parameter.

    Returns:
        The Neo4j result summary for the executed transaction.
    """
    result = tx.run(query, rows=batch)

    return result.consume()


def print_global_progress(
    import_name,
    event,
    current,
    total_rows,
    begin
):
    """Print the aggregated progress of the current import.

    This function is called by the main process after receiving a progress
    event from a worker. It calculates the global processing rate, estimated
    remaining time, global completion percentage, and progress of the
    partition associated with the latest event.

    Args:
        import_name: Name used to identify the current import.
        event: Progress information sent by a worker. It must contain the
            partition identifier, partition row counts, and batch timings.
        current: Total number of rows processed by all workers.
        total_rows: Total number of rows to import.
        begin: Timestamp recorded when the import started.
    """
    # Calculate the global processing rate since the import started.
    elapsed = time.time() - begin
    rows_per_second = current / elapsed if elapsed else 0

    # Estimate the remaining duration from the global processing rate.
    eta = (
        (total_rows - current) / rows_per_second
        if rows_per_second
        else 0
    )

    partition_total = event["partition_total"]
    partition_current = event["partition_current"]

    partition_percent = (
        partition_current / partition_total * 100
        if partition_total
        else 100
    )

    global_percent = (
        current / total_rows * 100
        if total_rows
        else 100
    )

    # flush=True makes the progress immediately visible in terminals and
    # container logs.
    print(
        f"### {import_name}: {current}/{total_rows} - "
        f"{global_percent:.2f}% - "
        f"debit: {rows_per_second:.0f} l/s - "
        f"ETA: {eta / 60:.0f} min | "
        f"partition {event['partition']}: "
        f"{partition_current}/{partition_total} "
        f"({partition_percent:.2f}%) - "
        f"load: {event['load_time']:.2f}s - "
        f"ingestion: {event['ingestion_time']:.2f}s ###",
        flush=True,
    )


def load_partition(
    cypher_query: str,
    batch_size: int,
    duckdb_file: str,
    table: str,
    partitions: list[str],
    partition_rows: dict[str, int]
) -> int:
    """Load one or several DuckDB partitions into Neo4j.

    This function is executed inside a worker process. It opens its own
    read-only DuckDB connection and Neo4j driver, selects the rows belonging
    to the requested partitions, and sends them to Neo4j in batches. When
    several partitions are given, their rows are read as a single stream so
    that the transactions are filled up to ``batch_size`` rows.

    After each batch, the worker sends a progress event through the global
    ``PROGRESS_QUEUE``. The main process uses these events to calculate and
    display the aggregated import progress.

    Args:
        cypher_query: Cypher query used to import one batch into Neo4j.
        batch_size: Maximum number of records in each Neo4j transaction.
        duckdb_file: Path to the DuckDB database file.
        table: Name of the DuckDB table containing the records.
        partitions: Identifiers of the export partitions to load.
        partition_rows: Mapping between partition identifiers and their total
            number of rows.

    Returns:
        Total number of rows imported from the partitions.
    """
    task_label = (
        partitions[0]
        if len(partitions) == 1
        else f"{len(partitions)} single-color partitions"
    )
    task_rows = sum(partition_rows[partition] for partition in partitions)

    # Each worker uses its own DuckDB connection and Neo4j driver because these
    # objects must not be shared between processes.
    connection = duckdb.connect(duckdb_file, read_only=True)
    # The result is streamed while Neo4j writes, so the DuckDB progress bar
    # would only clutter the import progress.
    connection.execute("SET enable_progress_bar = false")
    driver = open_driver()

    total = 0

    try:
        # Read only the requested partitions and exclude the technical column
        # that must not be imported into Neo4j.
        placeholders = ", ".join("?" for _ in partitions)
        query = f"""
            SELECT * EXCLUDE(export_part)
            FROM {table}
            WHERE export_part IN ({placeholders})
        """

        rows = read_dataset(connection, query, partitions)
        start_reload_batch = time.time()

        for batch in make_batches(rows, batch_size):
            # Measure the time required to retrieve and prepare the next batch.
            end_reload_batch = time.time()
            start_neo4j = time.time()

            # Open a Neo4j session for the batch and execute the write
            # transaction with automatic retry support.
            with driver.session(
                database=NEO4J_DATABASE,
            ) as neo4j_session:
                neo4j_session.execute_write(
                    write_batch,
                    cypher_query,
                    batch,
                )

            end_neo4j = time.time()
            total += len(batch)

            # Send the worker progress to the main process. Only the main
            # process is responsible for displaying the global progress.
            PROGRESS_QUEUE.put({
                "partition": task_label,
                "rows": len(batch),
                "partition_current": total,
                "partition_total": task_rows,
                "load_time": end_reload_batch - start_reload_batch,
                "ingestion_time": end_neo4j - start_neo4j,
            })

            # Start measuring the loading time of the next batch.
            start_reload_batch = time.time()

    finally:
        # Always release process-specific resources when the partition import
        # finishes or when an exception occurs.
        connection.close()
        driver.close()

    return total


def export_import(
    import_name: str,
    duckdb_file: str,
    table: str,
    cypher_query: str,
    batch_size: int,
    max_workers: int,
    partition_batches: list[list[list[str]]],
    partition_rows: dict[str, int]
) -> int:
    """Import all scheduled DuckDB partitions into Neo4j.

    Each item of ``partition_batches`` is a batch of independent tasks that
    can be processed in parallel, one worker per task. A task is a list of
    partitions loaded sequentially by the same worker. The batches themselves
    are processed sequentially to prevent concurrent workers from accessing
    conflicting node partitions.

    Worker processes send progress events through a shared multiprocessing
    queue. The main process consumes these events, aggregates the processed
    row counts, and displays the global import progress.

    Args:
        import_name: Name used to identify the import in progress messages.
        duckdb_file: Path to the DuckDB database file.
        table: Name of the DuckDB table containing the records.
        cypher_query: Cypher query used to import each record batch.
        batch_size: Maximum number of records in each Neo4j transaction.
        max_workers: Maximum number of worker processes.
        partition_batches: Ordered list of batches. The tasks of a batch are
            processed in parallel; each task is a list of partitions.
        partition_rows: Mapping between partition identifiers and their total
            number of rows.

    Returns:
        Total number of rows imported into Neo4j.
    """
    begin = time.time()
    total_rows = sum(partition_rows.values())
    current = 0
    total = 0

    with Manager() as manager:
        progress_queue = manager.Queue()

        with ProcessPoolExecutor(
            max_workers=max_workers,
            initializer=init_worker,
            initargs=(progress_queue,),
        ) as pool:
            # Process batches sequentially and the tasks of each batch
            # concurrently.
            for batch_index, tasks in enumerate(
                partition_batches,
                1,
            ):
                pending_futures = {
                    pool.submit(
                        load_partition,
                        cypher_query,
                        batch_size,
                        duckdb_file,
                        table,
                        partitions,
                        partition_rows,
                    )
                    for partitions in tasks
                }

                batch_total = 0
                batch_reported = 0

                while pending_futures:
                    try:
                        event = progress_queue.get(timeout=0.2)
                    except Empty:
                        pass
                    else:
                        current += event["rows"]
                        batch_reported += event["rows"]

                        print_global_progress(
                            import_name,
                            event,
                            current,
                            total_rows,
                            begin,
                        )

                    completed_futures = {
                        future
                        for future in pending_futures
                        if future.done()
                    }

                    for future in completed_futures:
                        batch_total += future.result()

                    pending_futures -= completed_futures

                # Consume progress events that were queued immediately before
                # the workers completed.
                while batch_reported < batch_total:
                    event = progress_queue.get()

                    current += event["rows"]
                    batch_reported += event["rows"]

                    print_global_progress(
                        import_name,
                        event,
                        current,
                        total_rows,
                        begin,
                    )

                total += batch_total

                print(
                    f"@@@ {import_name} / batch "
                    f"{batch_index}/{len(partition_batches)} complete "
                    f"({len(tasks)} workers in parallel, "
                    f"{sum(len(partitions) for partitions in tasks)} "
                    f"partitions) @@@",
                    flush=True,
                )

    return total


def resolve_path(
    base_directory: str | Path,
    path: str | Path
) -> str:
    """Resolve a file path relative to a base directory.

    Absolute paths are returned unchanged. Relative paths are combined with
    ``base_directory``, which is typically the directory containing the
    configuration file.

    Args:
        base_directory: Directory used to resolve relative paths.
        path: Absolute or relative file path.

    Returns:
        The resulting path as a string.
    """
    base_directory = Path(base_directory)
    input_path = Path(path)

    # An absolute path does not depend on the configuration directory.
    if input_path.is_absolute():
        return str(input_path)

    # Resolve relative paths from the configuration file directory.
    return str(base_directory / input_path)




def compute_k1coloring(
    imports: list[dict],
    defaults: dict,
    force: bool
) -> None:
    """Build and color the partition conflict graphs needed by the imports.

    One conflict graph is built for each distinct number of dimensions
    (``len(path_keys)``) among the imports, with ``cpu_count`` partitions per
    dimension. Both colorings (disjoint and non-disjoint) are computed on it.

    Args:
        imports: Configuration of the path imports.
        defaults: Shared settings such as CPU count and partition database.
        force: Rebuild and recolor the graphs even if they already exist.
    """
    partition_count = defaults["cpu_count"]
    partition_database = defaults["partition_database"]

    driver = open_driver()

    try:
        ensure_partition_database(driver, partition_database)

        for dimensions in sorted({
            len(import_config["path_keys"])
            for import_config in imports
        }):
            build_partition_graph(
                driver,
                partition_database,
                partition_count,
                dimensions,
                force,
            )
    finally:
        driver.close()


def run_import(
    import_config: dict,
    defaults: dict,
    base_directory: str | Path
) -> None:
    """Prepare and execute one configured path import.

    The function reads the K-1 coloring batches previously computed for
    ``cpu_count`` partitions and ``len(path_keys)`` dimensions, prepares the
    partitioned DuckDB table, and imports the partitions color by color: the
    partitions of a color are imported in parallel, the colors sequentially.

    The DuckDB staging and the Neo4j loading durations are printed
    separately.

    Args:
        import_config: Configuration of the path import.
        defaults: Shared settings such as CPU count, batch size, DuckDB file
            path and partition database.
        base_directory: Directory used to resolve relative file paths.
    """
    import_name = import_config["name"]
    path_keys = import_config["path_keys"]
    nodes_disjoint = import_config["nodes_disjoint"]

    cpu_count = defaults["cpu_count"]
    batch_size = defaults["batch_size"]
    partition_database = defaults["partition_database"]

    # Use one data partition per path position and one worker process per
    # configured CPU.
    partition_count = cpu_count
    max_workers = cpu_count

    # Resolve paths relative to the configuration file directory.
    csv_file = resolve_path(
        base_directory,
        import_config["csv_file"],
    )
    duckdb_file = resolve_path(
        base_directory,
        defaults["duckdb_file"],
    )

    table = import_config["table"]
    cypher_query = import_config["cypher_query"]

    print(
        f"=== Start import: {import_name} ===",
        flush=True,
    )

    # Read the batches first to fail fast when the coloring is missing.
    driver = open_driver()

    try:
        color_batches = k1coloring_batches(
            driver,
            partition_database,
            partition_count,
            len(path_keys),
            nodes_disjoint,
        )
    finally:
        driver.close()

    time_staging = time.time()

    prepare_paths(
        csv_file,
        duckdb_file,
        table,
        partition_count,
        path_keys,
    )

    # Only keep the partitions containing data, and drop the colors left
    # empty, to avoid starting workers with nothing to import.
    partition_rows = partition_rows_count(duckdb_file, table)
    non_empty_batches = [
        batch
        for batch in (
            [
                partition
                for partition in partitions
                if partition in partition_rows
            ]
            for partitions in color_batches
        )
        if batch
    ]

    # Colors with several partitions run in parallel, one worker per
    # partition.
    partition_batches = [
        [[partition] for partition in batch]
        for batch in non_empty_batches
        if len(batch) > 1
    ]

    # Colors with a single partition gain nothing from the batch scheduling.
    # They are grouped into one final task processed by a single worker,
    # alone, so its transactions are filled up to batch_size rows without
    # waiting between colors.
    single_partitions = [
        batch[0]
        for batch in non_empty_batches
        if len(batch) == 1
    ]

    if single_partitions:
        partition_batches.append([single_partitions])

    time_staging = time.time() - time_staging

    print(
        f"--- {import_name}: {len(partition_rows)} non-empty partitions "
        f"from {len(non_empty_batches)} K-1 coloring batches: "
        f"{len(partition_batches) - bool(single_partitions)} parallel "
        f"batches + {len(single_partitions)} single-color partitions "
        f"in a final single-worker batch ---",
        flush=True,
    )

    time_loading = time.time()

    total = export_import(
        import_name,
        duckdb_file,
        table,
        cypher_query,
        batch_size,
        max_workers,
        partition_batches,
        partition_rows,
    )

    time_loading = time.time() - time_loading

    print(
        f"=== Import complete: {import_name} / {total} lines - "
        f"DuckDB staging: {time_staging:.1f}s - "
        f"Neo4j loading: {time_loading:.1f}s ===",
        flush=True,
    )


MODES = ("all", "coloring", "import")


if __name__ == "__main__":
    # Usage: python import_graph.py <config.json> [all|coloring|import]
    # - coloring: (re)build the partition graphs and run K-1 coloring only.
    # - import: import the CSV files using the existing K-1 coloring.
    # - all (default): compute the K-1 coloring if missing, then import.
    mode = sys.argv[2] if len(sys.argv) > 2 else "all"

    if mode not in MODES:
        sys.exit(f"Unknown mode '{mode}', expected one of: {', '.join(MODES)}")

    time_total = time.time()
    config_file = Path(sys.argv[1]).resolve()

    with open(config_file, encoding="utf-8") as file:
        config = json.load(file)

    defaults = config["defaults"]

    if mode in ("all", "coloring"):
        time_coloring = time.time()
        compute_k1coloring(
            config["imports"],
            defaults,
            force=mode == "coloring",
        )
        print(f"\nK-1 coloring time: {time.time() - time_coloring} seconds\n", flush=True)

    if mode in ("all", "import"):
        for import_config in config["imports"]:
            time_table = time.time()
            run_import(import_config, defaults, config_file.parent)
            print(f"\nImport time for {import_config['table']}: {time.time() - time_table} seconds\n", flush=True)

    print(f"\nTotal time: {time.time() - time_total} seconds\n", flush=True)
