// CSV files must be copied to the import directory of the Neo4j database before running this script.
// This script loads the path CSV files into a Neo4j database using concurrent transactions and disjoint processing to improve performance and avoid deadlocks.
// These Cypher queries are equivalent to those used in import_graph_config.json.
// DISJOINT BY lists the primary key of every node of the path: two batches sharing a value for any of these expressions are never run concurrently.

// Create the constraints
CREATE CONSTRAINT person_id IF NOT EXISTS FOR (n:Person) REQUIRE n.id IS UNIQUE;
CREATE CONSTRAINT contract_id IF NOT EXISTS FOR (n:Contract) REQUIRE n.id IS UNIQUE;
CREATE CONSTRAINT vehicle_id IF NOT EXISTS FOR (n:Vehicle) REQUIRE n.id IS UNIQUE;
CREATE CONSTRAINT address_id IF NOT EXISTS FOR (n:Address) REQUIRE n.id IS UNIQUE;

// Create PATH_INSURANCE paths: (:Person)-[:SIGNED]->(:Contract)-[:INSURES]->(:Vehicle)-[:PARKED_AT]->(:Address)
CYPHER 25
LOAD CSV WITH HEADERS FROM 'file:///PATH_INSURANCE.csv' AS row
CALL (row) {
    MERGE (p:Person {id: row.person_id})
    MERGE (c:Contract {id: row.contract_id})
    MERGE (v:Vehicle {id: row.vehicle_id})
    MERGE (a:Address {id: row.address_id})
    MERGE (p)-[:SIGNED]->(c)
    MERGE (c)-[:INSURES]->(v)
    MERGE (v)-[:PARKED_AT]->(a)
} IN 6 CONCURRENT TRANSACTIONS OF 5000 ROWS DISJOINT BY (row.person_id, row.contract_id, row.vehicle_id, row.address_id);

// Create PATH_KNOWS paths: (:Person)-[:KNOWS]->(:Person)-[:KNOWS]->(:Person)-[:KNOWS]->(:Person)
CYPHER 25
LOAD CSV WITH HEADERS FROM 'file:///PATH_KNOWS.csv' AS row
CALL (row) {
    MERGE (p1:Person {id: row.person1_id})
    MERGE (p2:Person {id: row.person2_id})
    MERGE (p3:Person {id: row.person3_id})
    MERGE (p4:Person {id: row.person4_id})
    MERGE (p1)-[:KNOWS]->(p2)
    MERGE (p2)-[:KNOWS]->(p3)
    MERGE (p3)-[:KNOWS]->(p4)
} IN 6 CONCURRENT TRANSACTIONS OF 5000 ROWS DISJOINT BY (row.person1_id, row.person2_id, row.person3_id, row.person4_id);
