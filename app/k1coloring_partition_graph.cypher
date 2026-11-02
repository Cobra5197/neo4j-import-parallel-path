// Partition conflict graph and K-1 coloring, as run by import_graph.py.
// Run these queries on the `partitions` database (:use partitions) to inspect
// or reproduce the parallel batches manually.

// Set parameters
// p: number of partitions per dimension (number of CPUs)
// x: number of dimensions (number of nodes in the path)
:param {p: 6, x: 4};

// Create one Partition node per combination of partition values
CYPHER 25
WITH $p AS p, $x AS x
UNWIND range(0, toInteger(p ^ x) - 1) AS i
CALL (p, x, i) {
    WITH [
        k IN range(x - 1, 0, -1) |
        toString(toInteger(i / (p ^ k)) % p)
    ] AS combination
    CREATE (:Partition {
        id: string.join(combination, '-'),
        p: p,
        dimensions: x,
        values: combination
    })
} IN TRANSACTIONS OF 10000 ROWS;

// Same node set at every position (e.g. Person/Person/Person/Person):
// two partitions conflict when they share at least one value
MATCH (n1:Partition), (n2:Partition)
WHERE n1 < n2
AND any(value IN n1.values WHERE value IN n2.values)
CALL (n1, n2) {
    CREATE (n1)-[:SHARES_PARTITION_NOT_DISJOINT]->(n2)
} IN TRANSACTIONS OF 50000 ROWS;

// Different node set at each position (e.g. Person/Contract/Vehicle/Address):
// two partitions conflict when they have the same value at the same position
MATCH (n1:Partition), (n2:Partition)
WHERE n1 < n2
AND any(position IN range(0, size(n1.values) - 1) WHERE n1.values[position] = n2.values[position])
CALL (n1, n2) {
    CREATE (n1)-[:SHARES_PARTITION_DISJOINT]->(n2)
} IN TRANSACTIONS OF 50000 ROWS;

// K-1 coloring on the non-disjoint conflict graph
// (partitions without any conflict, only possible when p = 1, are not projected)
CYPHER runtime=parallel
MATCH (source:Partition)-[:SHARES_PARTITION_NOT_DISJOINT]->(target)
RETURN gds.graph.project(
    'graph_not_disjoint',
    source,
    target,
    {},
    {undirectedRelationshipTypes: ['*']}
) AS graph;

CALL gds.k1coloring.write('graph_not_disjoint', {writeProperty: 'batch_not_disjoint', maxIterations: 100})
YIELD nodeCount, colorCount, ranIterations, didConverge
RETURN nodeCount, colorCount, ranIterations, didConverge;

CALL gds.graph.drop('graph_not_disjoint', false) YIELD graphName RETURN graphName;

// K-1 coloring on the disjoint conflict graph
CYPHER runtime=parallel
MATCH (source:Partition)-[:SHARES_PARTITION_DISJOINT]->(target)
RETURN gds.graph.project(
    'graph_disjoint',
    source,
    target,
    {},
    {undirectedRelationshipTypes: ['*']}
) AS graph;

CALL gds.k1coloring.write('graph_disjoint', {writeProperty: 'batch_disjoint', maxIterations: 100})
YIELD nodeCount, colorCount, ranIterations, didConverge
RETURN nodeCount, colorCount, ranIterations, didConverge;

CALL gds.graph.drop('graph_disjoint', false) YIELD graphName RETURN graphName;

// Batches: partitions sharing the same color can be imported in parallel
MATCH (n:Partition)
RETURN n.batch_not_disjoint AS batch, collect(n.id) AS partitions
ORDER BY batch;

MATCH (n:Partition)
RETURN n.batch_disjoint AS batch, collect(n.id) AS partitions
ORDER BY batch;
