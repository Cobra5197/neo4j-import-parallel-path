# Neo4j Import Parallel Path

A Python tool for bulk importing large datasets of paths into Neo4j graph databases.

## Why this project

Importing a path `(N1)-[R1]->(N2)-[R2]->(N3)-[R3]->(N4)` with a single Cypher query locks several nodes at once. When the same nodes appear in many paths, importing in parallel causes lock contention and deadlocks in Neo4j.

This tool partitions each node of the path by hashing its primary key, builds a conflict graph between the path partitions, and runs the [K-1 Coloring](https://neo4j.com/docs/graph-data-science/current/algorithms/k1coloring/) algorithm from the Neo4j Graph Data Science library on it. Partitions with the same color never share a node partition: they are imported in parallel, and colors are imported one after the other.

Read the Medium articles:
- [Massive Parallel Imports in Neo4j Without Deadlock and Lock Contention](https://medium.com/neo4j/massive-parallel-imports-in-neo4j-without-deadlock-and-lock-contention-2c003a48d49a)
- [Implementation of the Neo4j Import Without Deadlock and Lock Contention](https://medium.com/neo4j/implementation-of-the-neo4j-import-without-deadlock-and-lock-contention-1755862e6243)
- Parallel Import of Paths into Neo4j Without Deadlock and Lock Contention using K-1 Coloring

This approach can be replicated with any Neo4j drivers and and not necessarily to create nodes/relationships (e.g delete nodes/relationships).

## How it works

For each import defined in [the configuration](app/import_graph_config.json):

1. DuckDB reads the CSV file and assigns each row to a partition such as `0-3-1-5`: one value per path node, computed as `hash(id) % p`, where `p` is the number of CPUs.
2. The partition conflict graph is created in the `partitions` database: one `Partition` node per combination, i.e. `p^x` nodes where `x` is the number of nodes in the path, and two kinds of conflict relationships:
   - `SHARES_PARTITION_DISJOINT`: same value at the same position. Used when each path position holds a different label (e.g. `Person/Contract/Vehicle/Address`).
   - `SHARES_PARTITION_NOT_DISJOINT`: at least one common value. Used when the path positions hold the same label (e.g. `Person/Person/Person/Person`).
3. K-1 Coloring is run on both conflict graphs (GDS) and the colors are written on the `Partition` nodes. Each graph is identified by its `p` and `x` properties and is reused by later runs with the same parameters.
4. The partitions are imported color by color: all the partitions of a color run in parallel, one worker per partition. Colors containing a single partition gain nothing from this scheduling: they are grouped into one final batch processed alone by a single worker, which fills its transactions up to `batch_size` rows.

The equivalent Cypher queries are available [here](app/k1coloring_partition_graph.cypher).

An equivalent pure-Cypher import, reading the CSV files with `LOAD CSV` and scheduling the batches with `CALL { ... } IN CONCURRENT TRANSACTIONS ... DISJOINT BY`, is available [here](app/cypher_queries_with_disjoint_by.cypher). Copy the CSV files to the `neo4j/import` directory before running it.

### Combinatorial explosion

The conflict graph contains `p^x` nodes and `p^x * (p^x - 1) / 2` pairs to evaluate. With the defaults (`p = 6`, `x = 4`): 1,296 partitions and 839,160 pairs. With `p = 10` and `x = 8`: 100 million partitions and about 5 quadrillion pairs. Keep the number of CPUs and the number of nodes per path small.

### Parallelism

A batch can never contain more than `p` partitions. For disjoint node sets, the optimum is `p^(x-1)` batches of `p` partitions. For non-disjoint node sets, a partition using `d` distinct values prevents all the partitions sharing one of them from running, so parallelism drops quickly when `x` gets close to `p`: with `p = 6` and `x = 4`, a path whose 4 nodes fall in 4 different partitions can only run alongside partitions using the 2 remaining values.

## Important point

The approach presented in this demo requires `block` format storage, available only with Neo4j Enterprise Edition.
Block format was introduced with Neo4j 5.14 and became the default storage format with Neo4j 5.22.

## Launch the demo

This Docker Compose setup deploys Neo4j Enterprise 2026.09.0 (evaluation license) with the APOC and Graph Data Science plugins, alongside a custom Python application connected to Neo4j. The Neo4j container is limited to 20 GB of RAM, including an 8 GB heap and a 10 GB page cache. The Python version and installed libraries are defined in the Dockerfile and its dependency file `requirements.txt`.

The Neo4j data directory is stored in the `neo4j-data` Docker named volume rather than in a folder of the host. On Windows and macOS, a bind-mounted host folder makes store file growth very slow: concurrent transactions then wait for each other while the store files are extended, which hides the benefit of any parallel import.

By default, the import is configured to use 6 CPUs. You can update the `cpu_count` parameter [here](app/import_graph_config.json).

1. Start the containers:
```shell
docker compose -f docker-compose.yml up -d
```

2. Connect via the [Neo4j Browser](http://localhost:7474/browser/) with the credentials:
- Database user: neo4j
- Password: password

3. Check the `neo4j` database storage format:
```cypher
// neo4j database must have the value: "block-block-1.1"
SHOW DATABASES YIELD * RETURN name, store;
```

4. Create the unique constraints:
```cypher
// Create the constraints
CREATE CONSTRAINT person_id FOR (n:Person) REQUIRE n.id IS UNIQUE;
CREATE CONSTRAINT contract_id FOR (n:Contract) REQUIRE n.id IS UNIQUE;
CREATE CONSTRAINT vehicle_id FOR (n:Vehicle) REQUIRE n.id IS UNIQUE;
CREATE CONSTRAINT address_id FOR (n:Address) REQUIRE n.id IS UNIQUE;
```

5. Generate the path datasets in `app/data` (10,000,000 paths per file by default, about 1.5 GB per file and a few minutes):
```shell
docker compose run --remove-orphans python-service python generate_paths.py
```

The number of paths can be passed as an argument, e.g. `python generate_paths.py 500000` for a smaller dataset. The pool sizes scale with the number of paths, so each node appears in the same number of paths on average.

6. Start the parallel import:
```shell
docker compose run --remove-orphans python-service python import_graph.py import_graph_config.json
```

The K-1 Coloring computation and the import can also be run separately with a second argument:
- `coloring`: (re)build the partition graphs and run K-1 Coloring only.
- `import`: import the CSV files using the K-1 Coloring already computed. It fails if the coloring is missing.
- `all` (default): compute the K-1 Coloring if missing, then import.

```shell
docker compose run --remove-orphans python-service python import_graph.py import_graph_config.json coloring
docker compose run --remove-orphans python-service python import_graph.py import_graph_config.json import
```

7. Inspect the K-1 Coloring batches:
```cypher
:use partitions
MATCH (n:Partition)
RETURN n.batch_disjoint AS batch, collect(n.id) AS partitions
ORDER BY batch;
```

## Turn-off resources

Stop the container (`-v` also deletes the `neo4j-data` volume, therefore the Neo4j databases):
```shell
docker compose -f docker-compose.yml down -v --remove-orphans
```
