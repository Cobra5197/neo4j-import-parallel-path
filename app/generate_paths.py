# -*- coding: utf-8 -*-

"""Generate the path datasets used by the parallel import demo.

Two CSV files are produced, each row describing a path of 4 nodes and 3
relationships ``(N1)-[R1]->(N2)-[R2]->(N3)-[R3]->(N4)``:

- ``data/PATH_INSURANCE.csv`` (disjoint node sets):
  ``(:Person)-[:SIGNED]->(:Contract)-[:INSURES]->(:Vehicle)-[:PARKED_AT]->(:Address)``
- ``data/PATH_KNOWS.csv`` (non-disjoint node set):
  ``(:Person)-[:KNOWS]->(:Person)-[:KNOWS]->(:Person)-[:KNOWS]->(:Person)``

Node identifiers are drawn from pools much smaller than the number of paths,
so the same nodes appear in many paths. Importing these files naively with
several concurrent workers therefore leads to lock contention and deadlocks.

The pool sizes are proportional to the number of paths, so each node appears
in the same number of paths on average whatever the dataset size.

Usage:
    python generate_paths.py [path_count] [output_directory]

By default, 10,000,000 paths are generated per file (about 1.5 GB each).
"""

import csv
import random
import sys
import uuid
from pathlib import Path


SEED = 42

DEFAULT_PATH_COUNT = 10_000_000

# Pool sizes for REFERENCE_PATH_COUNT paths, scaled with the number of paths.
REFERENCE_PATH_COUNT = 500_000
PERSON_COUNT = 50_000
CONTRACT_COUNT = 100_000
VEHICLE_COUNT = 80_000
ADDRESS_COUNT = 20_000


def make_ids(rng: random.Random, count: int) -> list[str]:
    """Return ``count`` reproducible UUID4 strings generated from ``rng``."""
    return [
        str(uuid.UUID(int=rng.getrandbits(128), version=4))
        for _ in range(count)
    ]


def write_csv(file: Path, header: list[str], rows) -> None:
    with open(file, "w", newline="", encoding="utf-8") as output:
        writer = csv.writer(output)
        writer.writerow(header)
        writer.writerows(rows)

    print(f"{file} written", flush=True)


if __name__ == "__main__":
    path_count = (
        int(sys.argv[1]) if len(sys.argv) > 1 else DEFAULT_PATH_COUNT
    )
    data_directory = (
        Path(sys.argv[2]) if len(sys.argv) > 2
        else Path(__file__).resolve().parent / "data"
    )
    data_directory.mkdir(exist_ok=True)

    scale = path_count / REFERENCE_PATH_COUNT
    rng = random.Random(SEED)

    persons = make_ids(rng, max(4, round(PERSON_COUNT * scale)))
    contracts = make_ids(rng, max(1, round(CONTRACT_COUNT * scale)))
    vehicles = make_ids(rng, max(1, round(VEHICLE_COUNT * scale)))
    addresses = make_ids(rng, max(1, round(ADDRESS_COUNT * scale)))

    # Disjoint node sets: each position of the path holds a different label.
    write_csv(
        data_directory / "PATH_INSURANCE.csv",
        ["person_id", "contract_id", "vehicle_id", "address_id"],
        (
            [
                rng.choice(persons),
                rng.choice(contracts),
                rng.choice(vehicles),
                rng.choice(addresses),
            ]
            for _ in range(path_count)
        ),
    )

    # Non-disjoint node set: every position of the path holds a Person. The 4
    # persons of a path are distinct to avoid self-loops.
    write_csv(
        data_directory / "PATH_KNOWS.csv",
        ["person1_id", "person2_id", "person3_id", "person4_id"],
        (rng.sample(persons, 4) for _ in range(path_count)),
    )
