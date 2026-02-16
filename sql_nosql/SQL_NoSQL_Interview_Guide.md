# SQL & NoSQL Interview Questions Guide

A comprehensive collection of easy-to-medium, frequently asked interview questions on SQL and NoSQL databases with practical queries and visual diagrams.

---

## Table of Contents

1. [SQL Fundamentals](#1-sql-fundamentals)
2. [SQL Joins](#2-sql-joins)
3. [SQL Aggregations & Grouping](#3-sql-aggregations--grouping)
4. [SQL Subqueries & CTEs](#4-sql-subqueries--ctes)
5. [SQL Window Functions](#5-sql-window-functions)
6. [SQL Indexes & Performance](#6-sql-indexes--performance)
7. [SQL Normalization](#7-sql-normalization)
8. [SQL Transactions & ACID](#8-sql-transactions--acid)
9. [NoSQL Fundamentals](#9-nosql-fundamentals)
10. [NoSQL Types & Data Models](#10-nosql-types--data-models)
11. [MongoDB Queries](#11-mongodb-queries)
12. [Azure Cosmos DB Queries](#12-azure-cosmos-db-queries)
13. [NoSQL Design Patterns](#13-nosql-design-patterns)
14. [SQL vs NoSQL Comparison](#14-sql-vs-nosql-comparison)
15. [Scenario-Based Questions](#15-scenario-based-questions)

---

## Sample Schema Used Throughout

```mermaid
erDiagram
    EMPLOYEES {
        int emp_id PK
        varchar name
        int dept_id FK
        decimal salary
        date hire_date
        int manager_id FK
    }
    DEPARTMENTS {
        int dept_id PK
        varchar dept_name
        varchar location
    }
    ORDERS {
        int order_id PK
        int customer_id FK
        date order_date
        decimal total_amount
        varchar status
    }
    CUSTOMERS {
        int customer_id PK
        varchar name
        varchar email
        varchar city
    }
    PRODUCTS {
        int product_id PK
        varchar product_name
        decimal price
        int category_id FK
    }
    ORDER_ITEMS {
        int item_id PK
        int order_id FK
        int product_id FK
        int quantity
        decimal unit_price
    }

    DEPARTMENTS ||--o{ EMPLOYEES : "has"
    EMPLOYEES ||--o{ EMPLOYEES : "manages"
    CUSTOMERS ||--o{ ORDERS : "places"
    ORDERS ||--o{ ORDER_ITEMS : "contains"
    PRODUCTS ||--o{ ORDER_ITEMS : "included_in"
```

---

# PART 1: SQL

---

## 1. SQL Fundamentals

### Q1: What is SQL and what are its sub-languages?

**Answer:** SQL (Structured Query Language) is a standard language for managing relational databases. It has the following sub-languages:

```mermaid
mindmap
  root((SQL))
    DDL
      CREATE
      ALTER
      DROP
      TRUNCATE
    DML
      SELECT
      INSERT
      UPDATE
      DELETE
    DCL
      GRANT
      REVOKE
    TCL
      COMMIT
      ROLLBACK
      SAVEPOINT
```

| Sub-language | Full Form | Purpose |
|---|---|---|
| **DDL** | Data Definition Language | Define/modify database structure |
| **DML** | Data Manipulation Language | Query and modify data |
| **DCL** | Data Control Language | Control access permissions |
| **TCL** | Transaction Control Language | Manage transactions |

---

### Q2: What is the difference between `DELETE`, `TRUNCATE`, and `DROP`?

**Answer:**

| Feature | DELETE | TRUNCATE | DROP |
|---|---|---|---|
| **Type** | DML | DDL | DDL |
| **Removes** | Specific rows (with WHERE) | All rows | Entire table |
| **Rollback** | Yes (if in transaction) | No (in most RDBMS) | No |
| **Triggers** | Fires row-level triggers | Does NOT fire triggers | N/A |
| **Speed** | Slower (row-by-row) | Faster (deallocates pages) | Fastest |
| **Identity Reset** | No | Yes | N/A |

```sql
-- DELETE: Remove specific rows
DELETE FROM employees WHERE dept_id = 5;

-- TRUNCATE: Remove all rows, keep structure
TRUNCATE TABLE employees;

-- DROP: Remove the entire table
DROP TABLE employees;
```

---

### Q3: What is the difference between `WHERE` and `HAVING`?

**Answer:**

| Feature | WHERE | HAVING |
|---|---|---|
| **Filters** | Individual rows | Grouped results |
| **Used with** | SELECT, UPDATE, DELETE | Only with GROUP BY |
| **Aggregate functions** | Cannot use | Can use |
| **Execution order** | Before GROUP BY | After GROUP BY |

```sql
-- WHERE: Filter rows before grouping
SELECT dept_id, AVG(salary) AS avg_salary
FROM employees
WHERE hire_date > '2020-01-01'
GROUP BY dept_id;

-- HAVING: Filter groups after aggregation
SELECT dept_id, AVG(salary) AS avg_salary
FROM employees
GROUP BY dept_id
HAVING AVG(salary) > 50000;

-- Combined
SELECT dept_id, AVG(salary) AS avg_salary
FROM employees
WHERE hire_date > '2020-01-01'
GROUP BY dept_id
HAVING AVG(salary) > 50000;
```

```mermaid
flowchart LR
    A[FROM] --> B[WHERE]
    B --> C[GROUP BY]
    C --> D[HAVING]
    D --> E[SELECT]
    E --> F[ORDER BY]
    F --> G[LIMIT]
```

---

### Q4: What is the difference between `UNION` and `UNION ALL`?

**Answer:**

- **UNION** — Combines results and **removes duplicates** (slower, performs DISTINCT).
- **UNION ALL** — Combines results and **keeps duplicates** (faster, no dedup).

```sql
-- UNION: removes duplicates
SELECT city FROM customers
UNION
SELECT location FROM departments;

-- UNION ALL: keeps duplicates
SELECT city FROM customers
UNION ALL
SELECT location FROM departments;
```

> **Interview Tip:** Always prefer `UNION ALL` when you know there are no duplicates or duplicates are acceptable — it's significantly faster.

---

### Q5: What are `NULL` values and how do you handle them?

**Answer:** `NULL` represents an unknown or missing value. It is NOT zero or an empty string.

```sql
-- Check for NULL
SELECT * FROM employees WHERE manager_id IS NULL;

-- Check for NOT NULL
SELECT * FROM employees WHERE manager_id IS NOT NULL;

-- COALESCE: Return first non-null value
SELECT name, COALESCE(manager_id, 0) AS manager_id FROM employees;

-- IFNULL / ISNULL (vendor-specific)
SELECT name, IFNULL(manager_id, 0) FROM employees;       -- MySQL
SELECT name, ISNULL(manager_id, 0) FROM employees;       -- SQL Server

-- NVL (Oracle)
SELECT name, NVL(manager_id, 0) FROM employees;
```

> **Key Rule:** Any comparison with NULL returns UNKNOWN (not TRUE or FALSE). `NULL = NULL` is **not** TRUE.

---

## 2. SQL Joins

### Q6: Explain different types of SQL JOINs with examples.

**Answer:**

```mermaid
flowchart TB
    subgraph "JOIN Types"
        A["INNER JOIN<br/>Only matching rows"]
        B["LEFT JOIN<br/>All left + matching right"]
        C["RIGHT JOIN<br/>All right + matching left"]
        D["FULL OUTER JOIN<br/>All rows from both"]
        E["CROSS JOIN<br/>Cartesian product"]
        F["SELF JOIN<br/>Table joined with itself"]
    end
```

```mermaid
flowchart LR
    subgraph "INNER JOIN"
        direction LR
        A1((A)) --- AB1((A∩B)) --- B1((B))
        style AB1 fill:#4CAF50,color:white
    end
    subgraph "LEFT JOIN"
        direction LR
        A2((A)) --- AB2((A∩B)) --- B2((B))
        style A2 fill:#2196F3,color:white
        style AB2 fill:#2196F3,color:white
    end
    subgraph "RIGHT JOIN"
        direction LR
        A3((A)) --- AB3((A∩B)) --- B3((B))
        style AB3 fill:#FF9800,color:white
        style B3 fill:#FF9800,color:white
    end
    subgraph "FULL OUTER JOIN"
        direction LR
        A4((A)) --- AB4((A∩B)) --- B4((B))
        style A4 fill:#9C27B0,color:white
        style AB4 fill:#9C27B0,color:white
        style B4 fill:#9C27B0,color:white
    end
```

```sql
-- INNER JOIN: Only employees who belong to a department
SELECT e.name, d.dept_name
FROM employees e
INNER JOIN departments d ON e.dept_id = d.dept_id;

-- LEFT JOIN: All employees, even those without a department
SELECT e.name, d.dept_name
FROM employees e
LEFT JOIN departments d ON e.dept_id = d.dept_id;

-- RIGHT JOIN: All departments, even those without employees
SELECT e.name, d.dept_name
FROM employees e
RIGHT JOIN departments d ON e.dept_id = d.dept_id;

-- FULL OUTER JOIN: All employees and all departments
SELECT e.name, d.dept_name
FROM employees e
FULL OUTER JOIN departments d ON e.dept_id = d.dept_id;

-- CROSS JOIN: Every employee paired with every department
SELECT e.name, d.dept_name
FROM employees e
CROSS JOIN departments d;

-- SELF JOIN: Find each employee's manager name
SELECT e.name AS employee, m.name AS manager
FROM employees e
LEFT JOIN employees m ON e.manager_id = m.emp_id;
```

---

### Q7: Find employees who do NOT belong to any department.

**Answer:**

```sql
-- Using LEFT JOIN + NULL check
SELECT e.name
FROM employees e
LEFT JOIN departments d ON e.dept_id = d.dept_id
WHERE d.dept_id IS NULL;

-- Using NOT EXISTS (often more efficient)
SELECT e.name
FROM employees e
WHERE NOT EXISTS (
    SELECT 1 FROM departments d WHERE d.dept_id = e.dept_id
);

-- Using NOT IN (be careful with NULLs)
SELECT e.name
FROM employees e
WHERE e.dept_id NOT IN (
    SELECT dept_id FROM departments WHERE dept_id IS NOT NULL
);
```

---

### Q8: What is the difference between `ON` and `WHERE` in a JOIN?

**Answer:**

- **`ON`** — Defines the join condition. For OUTER JOINs, unmatched rows are still included.
- **`WHERE`** — Filters the final result set. For OUTER JOINs, it can eliminate unmatched rows.

```sql
-- LEFT JOIN with ON: Shows all employees, NULL for non-matching dept
SELECT e.name, d.dept_name
FROM employees e
LEFT JOIN departments d ON e.dept_id = d.dept_id AND d.location = 'NYC';

-- LEFT JOIN with WHERE: Filters OUT employees without NYC department
SELECT e.name, d.dept_name
FROM employees e
LEFT JOIN departments d ON e.dept_id = d.dept_id
WHERE d.location = 'NYC';
```

> **Key Difference:** Putting the filter in `ON` preserves the LEFT JOIN behavior. Putting it in `WHERE` effectively converts it to an INNER JOIN.

---

## 3. SQL Aggregations & Grouping

### Q9: Find the department with the highest average salary.

**Answer:**

```sql
-- Method 1: Using ORDER BY + LIMIT
SELECT d.dept_name, AVG(e.salary) AS avg_salary
FROM employees e
JOIN departments d ON e.dept_id = d.dept_id
GROUP BY d.dept_name
ORDER BY avg_salary DESC
LIMIT 1;

-- Method 2: Using subquery
SELECT d.dept_name, AVG(e.salary) AS avg_salary
FROM employees e
JOIN departments d ON e.dept_id = d.dept_id
GROUP BY d.dept_name
HAVING AVG(e.salary) = (
    SELECT MAX(avg_sal)
    FROM (
        SELECT AVG(salary) AS avg_sal
        FROM employees
        GROUP BY dept_id
    ) sub
);
```

---

### Q10: Find the count of employees in each department, including departments with zero employees.

**Answer:**

```sql
SELECT d.dept_name, COUNT(e.emp_id) AS emp_count
FROM departments d
LEFT JOIN employees e ON d.dept_id = e.dept_id
GROUP BY d.dept_name
ORDER BY emp_count DESC;
```

> **Important:** Use `COUNT(e.emp_id)` not `COUNT(*)`. `COUNT(*)` counts rows (including NULLs from LEFT JOIN), while `COUNT(e.emp_id)` only counts non-NULL values.

---

### Q11: Find duplicate records in a table.

**Answer:**

```sql
-- Find duplicate emails
SELECT email, COUNT(*) AS cnt
FROM customers
GROUP BY email
HAVING COUNT(*) > 1;

-- Find and display the full duplicate rows
SELECT *
FROM customers
WHERE email IN (
    SELECT email
    FROM customers
    GROUP BY email
    HAVING COUNT(*) > 1
);

-- Delete duplicates, keeping the one with the lowest ID
DELETE c1
FROM customers c1
INNER JOIN customers c2
ON c1.email = c2.email AND c1.customer_id > c2.customer_id;
```

---

### Q12: Find the top 3 highest-paid employees in each department.

**Answer:**

```sql
-- Using DENSE_RANK (handles ties)
SELECT *
FROM (
    SELECT e.name, d.dept_name, e.salary,
           DENSE_RANK() OVER (PARTITION BY e.dept_id ORDER BY e.salary DESC) AS rnk
    FROM employees e
    JOIN departments d ON e.dept_id = d.dept_id
) ranked
WHERE rnk <= 3;
```

---

## 4. SQL Subqueries & CTEs

### Q13: What is the difference between a Subquery and a CTE?

**Answer:**

```mermaid
flowchart TB
    subgraph "Subquery"
        A["Inline, nested inside<br/>another query"] --> B["Cannot reference itself"]
        B --> C["Can be correlated<br/>or non-correlated"]
    end
    subgraph "CTE (Common Table Expression)"
        D["Defined with WITH clause<br/>before main query"] --> E["Can be recursive"]
        E --> F["Improves readability<br/>and reusability"]
    end
```

```sql
-- Subquery: Employees earning above average
SELECT name, salary
FROM employees
WHERE salary > (SELECT AVG(salary) FROM employees);

-- CTE: Same query, more readable
WITH avg_salary AS (
    SELECT AVG(salary) AS avg_sal FROM employees
)
SELECT e.name, e.salary
FROM employees e, avg_salary a
WHERE e.salary > a.avg_sal;
```

---

### Q14: What is a Correlated Subquery?

**Answer:** A correlated subquery references columns from the outer query and is executed **once per row** of the outer query.

```sql
-- Find employees who earn more than the average salary of their department
SELECT e.name, e.salary, e.dept_id
FROM employees e
WHERE e.salary > (
    SELECT AVG(e2.salary)
    FROM employees e2
    WHERE e2.dept_id = e.dept_id   -- references outer query
);
```

```mermaid
sequenceDiagram
    participant Outer as Outer Query
    participant Inner as Correlated Subquery
    loop For each row in Outer
        Outer->>Inner: Pass current row's dept_id
        Inner->>Inner: Execute with dept_id filter
        Inner-->>Outer: Return result
        Outer->>Outer: Evaluate WHERE condition
    end
```

---

### Q15: Write a recursive CTE to find the employee hierarchy.

**Answer:**

```sql
WITH RECURSIVE emp_hierarchy AS (
    -- Base case: top-level managers (no manager)
    SELECT emp_id, name, manager_id, 1 AS level
    FROM employees
    WHERE manager_id IS NULL

    UNION ALL

    -- Recursive case: employees reporting to someone
    SELECT e.emp_id, e.name, e.manager_id, h.level + 1
    FROM employees e
    INNER JOIN emp_hierarchy h ON e.manager_id = h.emp_id
)
SELECT * FROM emp_hierarchy ORDER BY level, name;
```

```mermaid
graph TD
    CEO["CEO (Level 1)"] --> VP1["VP Engineering (Level 2)"]
    CEO --> VP2["VP Sales (Level 2)"]
    VP1 --> M1["Manager Dev (Level 3)"]
    VP1 --> M2["Manager QA (Level 3)"]
    VP2 --> M3["Manager Sales (Level 3)"]
    M1 --> E1["Developer 1 (Level 4)"]
    M1 --> E2["Developer 2 (Level 4)"]
    M2 --> E3["Tester 1 (Level 4)"]
```

---

## 5. SQL Window Functions

### Q16: What are Window Functions and how do they differ from GROUP BY?

**Answer:**

| Feature | GROUP BY | Window Functions |
|---|---|---|
| **Rows returned** | One row per group | All original rows |
| **Aggregation** | Collapses rows | Adds computed column |
| **Access to detail** | Lost after grouping | Preserved |

```mermaid
flowchart LR
    subgraph "GROUP BY"
        A["10 rows"] --> B["3 groups"]
    end
    subgraph "Window Function"
        C["10 rows"] --> D["10 rows + computed column"]
    end
```

```sql
-- GROUP BY: One row per department
SELECT dept_id, AVG(salary) FROM employees GROUP BY dept_id;

-- Window Function: All rows with department average alongside
SELECT name, dept_id, salary,
       AVG(salary) OVER (PARTITION BY dept_id) AS dept_avg
FROM employees;
```

---

### Q17: Explain ROW_NUMBER, RANK, and DENSE_RANK with an example.

**Answer:**

Given salaries: 5000, 5000, 4000, 3000

| Function | Row 1 | Row 2 | Row 3 | Row 4 |
|---|---|---|---|---|
| **ROW_NUMBER** | 1 | 2 | 3 | 4 |
| **RANK** | 1 | 1 | 3 | 4 |
| **DENSE_RANK** | 1 | 1 | 2 | 3 |

```sql
SELECT name, salary,
       ROW_NUMBER() OVER (ORDER BY salary DESC) AS row_num,
       RANK()       OVER (ORDER BY salary DESC) AS rank_val,
       DENSE_RANK() OVER (ORDER BY salary DESC) AS dense_rank_val
FROM employees;
```

- **ROW_NUMBER** — Always unique, arbitrary for ties
- **RANK** — Same rank for ties, skips next rank(s)
- **DENSE_RANK** — Same rank for ties, does NOT skip

---

### Q18: Find the running total of order amounts by date.

**Answer:**

```sql
SELECT order_id, order_date, total_amount,
       SUM(total_amount) OVER (ORDER BY order_date
                                ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
       AS running_total
FROM orders
ORDER BY order_date;
```

---

### Q19: Find the difference between each employee's salary and the next highest salary in their department.

**Answer:**

```sql
SELECT name, dept_id, salary,
       LEAD(salary) OVER (PARTITION BY dept_id ORDER BY salary DESC) AS next_salary,
       salary - LEAD(salary) OVER (PARTITION BY dept_id ORDER BY salary DESC) AS diff
FROM employees;
```

| Function | Description |
|---|---|
| **LEAD(col, n)** | Access value from **next** n-th row |
| **LAG(col, n)** | Access value from **previous** n-th row |

---

## 6. SQL Indexes & Performance

### Q20: What are indexes and what types exist?

**Answer:**

```mermaid
flowchart TB
    IDX["Indexes"] --> CL["Clustered Index<br/>Sorts actual data rows<br/>Only 1 per table"]
    IDX --> NCL["Non-Clustered Index<br/>Separate structure with pointers<br/>Multiple per table"]
    IDX --> UNQ["Unique Index<br/>Enforces uniqueness"]
    IDX --> COMP["Composite Index<br/>Multiple columns"]
    IDX --> COV["Covering Index<br/>Includes all query columns"]
    IDX --> FT["Full-Text Index<br/>For text search"]
```

```sql
-- Create a non-clustered index
CREATE INDEX idx_emp_dept ON employees(dept_id);

-- Create a composite index
CREATE INDEX idx_emp_dept_salary ON employees(dept_id, salary);

-- Create a unique index
CREATE UNIQUE INDEX idx_cust_email ON customers(email);

-- Drop an index
DROP INDEX idx_emp_dept;
```

---

### Q21: What is the order of columns in a composite index and why does it matter?

**Answer:** The **leftmost prefix rule** — a composite index on `(A, B, C)` can be used for queries filtering on:
- `A` ✅
- `A, B` ✅
- `A, B, C` ✅
- `B` ❌ (does not use the index)
- `B, C` ❌
- `A, C` ⚠️ (uses index for A only)

```sql
-- Index: CREATE INDEX idx ON employees(dept_id, salary, hire_date);

-- ✅ Uses index fully
SELECT * FROM employees WHERE dept_id = 1 AND salary > 50000 AND hire_date > '2023-01-01';

-- ✅ Uses index (leftmost prefix)
SELECT * FROM employees WHERE dept_id = 1 AND salary > 50000;

-- ❌ Cannot use index (missing leftmost column)
SELECT * FROM employees WHERE salary > 50000;
```

---

### Q22: How do you optimize a slow query?

**Answer:**

```mermaid
flowchart TD
    A["Slow Query"] --> B["Run EXPLAIN / EXPLAIN ANALYZE"]
    B --> C{"Full Table Scan?"}
    C -->|Yes| D["Add appropriate index"]
    C -->|No| E{"Too many rows?"}
    E -->|Yes| F["Add WHERE filters / LIMIT"]
    E -->|No| G{"Joins inefficient?"}
    G -->|Yes| H["Check join conditions<br/>and index on join columns"]
    G -->|No| I["Check for<br/>N+1 queries,<br/>subquery optimization,<br/>denormalization"]
```

**Key optimization techniques:**
1. Use `EXPLAIN` to analyze query plan
2. Add indexes on WHERE, JOIN, ORDER BY columns
3. Avoid `SELECT *` — select only needed columns
4. Avoid functions on indexed columns in WHERE (`WHERE YEAR(date_col) = 2024` ❌)
5. Use `EXISTS` instead of `IN` for large subqueries
6. Paginate with `LIMIT` and `OFFSET`

---

## 7. SQL Normalization

### Q23: Explain database normalization forms.

**Answer:**

```mermaid
flowchart LR
    UNF["Unnormalized"] --> 1NF["1NF<br/>Atomic values<br/>No repeating groups"]
    1NF --> 2NF["2NF<br/>1NF + No partial<br/>dependency"]
    2NF --> 3NF["3NF<br/>2NF + No transitive<br/>dependency"]
    3NF --> BCNF["BCNF<br/>3NF + Every determinant<br/>is a candidate key"]
```

| Normal Form | Rule | Example Violation |
|---|---|---|
| **1NF** | All columns have atomic (single) values | Column storing `"Java, Python"` |
| **2NF** | No partial dependency on composite key | Non-key column depends on part of composite PK |
| **3NF** | No transitive dependency | `emp_id → dept_id → dept_name` |
| **BCNF** | Every determinant is a candidate key | Stricter version of 3NF |

---

### Q24: What is denormalization and when would you use it?

**Answer:** Denormalization is intentionally adding redundancy to improve **read performance** at the cost of write complexity.

**Use when:**
- Read-heavy workloads (reporting, analytics)
- Reducing expensive JOINs
- Caching computed values (e.g., order total)

**Avoid when:**
- Write-heavy workloads
- Data consistency is critical
- Storage is a concern

---

## 8. SQL Transactions & ACID

### Q25: What are ACID properties?

**Answer:**

```mermaid
flowchart TB
    ACID["ACID Properties"] --> A["Atomicity<br/>All or nothing"]
    ACID --> C["Consistency<br/>Valid state transitions"]
    ACID --> I["Isolation<br/>Concurrent transactions<br/>don't interfere"]
    ACID --> D["Durability<br/>Committed data persists"]
```

| Property | Description | Example |
|---|---|---|
| **Atomicity** | Transaction is all-or-nothing | Bank transfer: debit AND credit both succeed or both fail |
| **Consistency** | DB moves from one valid state to another | Balance can't go negative if constraint exists |
| **Isolation** | Concurrent transactions don't see each other's uncommitted data | Two users updating same row |
| **Durability** | Once committed, data survives crashes | Power failure after COMMIT |

```sql
BEGIN TRANSACTION;

UPDATE accounts SET balance = balance - 500 WHERE account_id = 1;
UPDATE accounts SET balance = balance + 500 WHERE account_id = 2;

-- If both succeed
COMMIT;

-- If any fails
ROLLBACK;
```

---

### Q26: What are SQL isolation levels?

**Answer:**

| Isolation Level | Dirty Read | Non-Repeatable Read | Phantom Read |
|---|---|---|---|
| **READ UNCOMMITTED** | ✅ Possible | ✅ Possible | ✅ Possible |
| **READ COMMITTED** | ❌ Prevented | ✅ Possible | ✅ Possible |
| **REPEATABLE READ** | ❌ Prevented | ❌ Prevented | ✅ Possible |
| **SERIALIZABLE** | ❌ Prevented | ❌ Prevented | ❌ Prevented |

```mermaid
flowchart LR
    A["READ<br/>UNCOMMITTED<br/>(Fastest)"] --> B["READ<br/>COMMITTED<br/>(Default in most)"]
    B --> C["REPEATABLE<br/>READ<br/>(Default in MySQL)"]
    C --> D["SERIALIZABLE<br/>(Slowest, Safest)"]
    style A fill:#ff6b6b,color:white
    style D fill:#51cf66,color:white
```

- **Dirty Read** — Reading uncommitted data from another transaction
- **Non-Repeatable Read** — Same query returns different data within a transaction
- **Phantom Read** — New rows appear in a repeated query due to another transaction's INSERT

---

# PART 2: NoSQL

---

## 9. NoSQL Fundamentals

### Q27: What is NoSQL and why use it?

**Answer:** NoSQL (Not Only SQL) databases are non-relational databases designed for specific data models with flexible schemas.

```mermaid
flowchart TB
    WHY["Why NoSQL?"] --> A["Flexible Schema<br/>No fixed table structure"]
    WHY --> B["Horizontal Scaling<br/>Scale by adding servers"]
    WHY --> C["High Performance<br/>Optimized for specific patterns"]
    WHY --> D["Large Data Volumes<br/>Handles Big Data"]
    WHY --> E["Varied Data Types<br/>JSON, graphs, key-value"]
```

**Use NoSQL when:**
- Schema changes frequently
- Need horizontal scalability
- High-speed reads/writes at scale
- Data is semi-structured or unstructured
- Eventual consistency is acceptable

**Use SQL when:**
- Complex relationships between entities
- ACID transactions are critical
- Data is highly structured
- Complex queries with JOINs needed

---

## 10. NoSQL Types & Data Models

### Q28: What are the different types of NoSQL databases?

**Answer:**

```mermaid
flowchart TB
    NOSQL["NoSQL Types"] --> KV["Key-Value Store<br/>Redis, DynamoDB<br/>Simple key→value lookup"]
    NOSQL --> DOC["Document Store<br/>MongoDB, Cosmos DB<br/>JSON/BSON documents"]
    NOSQL --> COL["Column-Family<br/>Cassandra, HBase<br/>Wide-column storage"]
    NOSQL --> GRAPH["Graph Database<br/>Neo4j, Neptune<br/>Nodes & relationships"]
```

| Type | Best For | Example DBs | Data Model |
|---|---|---|---|
| **Key-Value** | Caching, sessions, simple lookups | Redis, DynamoDB, Memcached | `key → value` |
| **Document** | Content management, catalogs, user profiles | MongoDB, Cosmos DB, CouchDB | JSON/BSON documents |
| **Column-Family** | Time-series, IoT, analytics | Cassandra, HBase, ScyllaDB | Row key → column families |
| **Graph** | Social networks, recommendations, fraud detection | Neo4j, Amazon Neptune | Nodes + Edges |

---

### Q29: What is the CAP theorem?

**Answer:** The CAP theorem states that a distributed system can only guarantee **two out of three** properties simultaneously:

```mermaid
flowchart TB
    CAP["CAP Theorem"] --> C["Consistency<br/>All nodes see same data<br/>at the same time"]
    CAP --> A["Availability<br/>Every request gets<br/>a response"]
    CAP --> P["Partition Tolerance<br/>System works despite<br/>network failures"]

    C --- CA["CA Systems<br/>RDBMS (single node)"]
    C --- CP["CP Systems<br/>MongoDB, HBase, Redis"]
    A --- AP["AP Systems<br/>Cassandra, DynamoDB, CouchDB"]
```

> **Key Insight:** In distributed systems, network partitions are inevitable, so the real choice is between **CP** (consistency + partition tolerance) and **AP** (availability + partition tolerance).

---

### Q30: What is BASE vs ACID?

**Answer:**

| Property | ACID (SQL) | BASE (NoSQL) |
|---|---|---|
| | **A**tomicity | **B**asically **A**vailable |
| | **C**onsistency | **S**oft state |
| | **I**solation | **E**ventual consistency |
| | **D**urability | |
| **Philosophy** | Strong consistency | High availability |
| **Trade-off** | Lower availability | Eventual consistency |

```mermaid
flowchart LR
    ACID["ACID<br/>Strong Consistency<br/>Pessimistic"] <-->|"Trade-off"| BASE["BASE<br/>Eventual Consistency<br/>Optimistic"]
```

---

## 11. MongoDB Queries

### Q31: Basic MongoDB CRUD Operations

**Answer:**

```javascript
// CREATE - Insert a document
db.employees.insertOne({
    name: "John Doe",
    dept: "Engineering",
    salary: 75000,
    skills: ["Java", "Python", "SQL"],
    hire_date: new Date("2023-01-15")
});

// INSERT multiple
db.employees.insertMany([
    { name: "Jane Smith", dept: "Sales", salary: 65000 },
    { name: "Bob Wilson", dept: "Engineering", salary: 80000 }
]);

// READ - Find documents
db.employees.find({ dept: "Engineering" });                    // All in Engineering
db.employees.findOne({ name: "John Doe" });                    // First match
db.employees.find({ salary: { $gt: 70000 } });                // Salary > 70000
db.employees.find({ dept: "Engineering" }, { name: 1, salary: 1, _id: 0 }); // Projection

// UPDATE
db.employees.updateOne(
    { name: "John Doe" },
    { $set: { salary: 80000 } }
);
db.employees.updateMany(
    { dept: "Engineering" },
    { $inc: { salary: 5000 } }                                 // Increment salary by 5000
);

// DELETE
db.employees.deleteOne({ name: "John Doe" });
db.employees.deleteMany({ dept: "Sales" });
```

---

### Q32: MongoDB Query Operators

**Answer:**

```javascript
// Comparison Operators
db.employees.find({ salary: { $eq: 75000 } });    // Equal
db.employees.find({ salary: { $ne: 75000 } });    // Not equal
db.employees.find({ salary: { $gt: 50000 } });    // Greater than
db.employees.find({ salary: { $gte: 50000 } });   // Greater than or equal
db.employees.find({ salary: { $lt: 80000 } });    // Less than
db.employees.find({ salary: { $lte: 80000 } });   // Less than or equal
db.employees.find({ salary: { $in: [50000, 60000, 70000] } });  // In array
db.employees.find({ salary: { $nin: [50000, 60000] } });        // Not in array

// Logical Operators
db.employees.find({
    $and: [{ dept: "Engineering" }, { salary: { $gt: 70000 } }]
});

db.employees.find({
    $or: [{ dept: "Engineering" }, { dept: "Sales" }]
});

db.employees.find({
    salary: { $not: { $gt: 80000 } }
});

// Array Operators
db.employees.find({ skills: { $all: ["Java", "Python"] } });   // Has ALL elements
db.employees.find({ skills: { $size: 3 } });                    // Array size = 3
db.employees.find({ skills: { $elemMatch: { $eq: "Java" } } }); // Element match

// Exists & Type
db.employees.find({ manager_id: { $exists: true } });
db.employees.find({ salary: { $type: "number" } });
```

---

### Q33: MongoDB Aggregation Pipeline

**Answer:**

```mermaid
flowchart LR
    A["$match<br/>Filter docs"] --> B["$group<br/>Group & aggregate"]
    B --> C["$sort<br/>Sort results"]
    C --> D["$project<br/>Shape output"]
    D --> E["$limit<br/>Limit results"]
```

```javascript
// Average salary by department, sorted descending
db.employees.aggregate([
    { $match: { salary: { $gt: 0 } } },
    { $group: {
        _id: "$dept",
        avgSalary: { $avg: "$salary" },
        count: { $sum: 1 },
        maxSalary: { $max: "$salary" }
    }},
    { $sort: { avgSalary: -1 } },
    { $project: {
        department: "$_id",
        avgSalary: { $round: ["$avgSalary", 2] },
        count: 1,
        maxSalary: 1,
        _id: 0
    }}
]);

// Find top 3 highest paid employees per department
db.employees.aggregate([
    { $sort: { salary: -1 } },
    { $group: {
        _id: "$dept",
        employees: { $push: { name: "$name", salary: "$salary" } }
    }},
    { $project: {
        department: "$_id",
        topEmployees: { $slice: ["$employees", 3] },
        _id: 0
    }}
]);

// Unwind arrays and count skills
db.employees.aggregate([
    { $unwind: "$skills" },
    { $group: {
        _id: "$skills",
        count: { $sum: 1 }
    }},
    { $sort: { count: -1 } }
]);
```

---

### Q34: MongoDB Lookup (equivalent of SQL JOIN)

**Answer:**

```javascript
// Equivalent of SQL LEFT JOIN between orders and customers
db.orders.aggregate([
    {
        $lookup: {
            from: "customers",           // collection to join
            localField: "customer_id",   // field from orders
            foreignField: "customer_id", // field from customers
            as: "customer_info"          // output array field
        }
    },
    { $unwind: "$customer_info" },       // flatten the array
    { $project: {
        order_id: 1,
        total_amount: 1,
        "customer_info.name": 1,
        "customer_info.email": 1
    }}
]);
```

---

### Q35: How do you create indexes in MongoDB?

**Answer:**

```javascript
// Single field index
db.employees.createIndex({ name: 1 });           // Ascending
db.employees.createIndex({ salary: -1 });         // Descending

// Compound index
db.employees.createIndex({ dept: 1, salary: -1 });

// Unique index
db.customers.createIndex({ email: 1 }, { unique: true });

// Text index (for full-text search)
db.products.createIndex({ product_name: "text", description: "text" });
db.products.find({ $text: { $search: "wireless headphone" } });

// TTL index (auto-delete after time)
db.sessions.createIndex({ createdAt: 1 }, { expireAfterSeconds: 3600 });

// View existing indexes
db.employees.getIndexes();

// Drop an index
db.employees.dropIndex("name_1");
```

---

## 12. Azure Cosmos DB Queries

### Q36: Basic Cosmos DB SQL API Queries

**Answer:** Cosmos DB SQL API uses a SQL-like syntax to query JSON documents.

```sql
-- Select all documents
SELECT * FROM c

-- Filter with WHERE
SELECT c.name, c.salary
FROM c
WHERE c.dept = "Engineering"

-- Nested property access
SELECT c.name, c.address.city, c.address.zipcode
FROM c
WHERE c.address.city = "New York"

-- Array operations with IN
SELECT c.name
FROM c
WHERE c.dept IN ("Engineering", "Sales")

-- Check if property exists
SELECT c.name
FROM c
WHERE IS_DEFINED(c.manager_id)

-- String functions
SELECT c.name, UPPER(c.dept) AS department
FROM c
WHERE CONTAINS(c.name, "John")

-- Type checking
SELECT c.name
FROM c
WHERE IS_NUMBER(c.salary)
```

---

### Q37: Cosmos DB Aggregation and Advanced Queries

**Answer:**

```sql
-- Aggregation
SELECT c.dept,
       COUNT(1) AS emp_count,
       AVG(c.salary) AS avg_salary,
       MIN(c.salary) AS min_salary,
       MAX(c.salary) AS max_salary
FROM c
GROUP BY c.dept

-- Subquery
SELECT c.name, c.salary
FROM c
WHERE c.salary > (SELECT VALUE AVG(e.salary) FROM e)

-- Array functions
SELECT c.name,
       ARRAY_LENGTH(c.skills) AS skill_count,
       ARRAY_CONTAINS(c.skills, "Java") AS knows_java
FROM c

-- JOIN within a document (to flatten arrays)
SELECT c.name, s AS skill
FROM c
JOIN s IN c.skills
WHERE s = "Java"

-- ORDER BY with pagination
SELECT c.name, c.salary
FROM c
ORDER BY c.salary DESC
OFFSET 0 LIMIT 10

-- Computed properties
SELECT c.name,
       c.salary,
       c.salary * 12 AS annual_salary,
       c.salary > 70000 ? "Senior" : "Junior" AS level
FROM c
```

---

### Q38: What is a Partition Key in Cosmos DB and why is it important?

**Answer:**

```mermaid
flowchart TB
    CONTAINER["Cosmos DB Container"] --> P1["Partition 1<br/>dept = Engineering"]
    CONTAINER --> P2["Partition 2<br/>dept = Sales"]
    CONTAINER --> P3["Partition 3<br/>dept = HR"]

    P1 --> D1["Doc 1: John"]
    P1 --> D2["Doc 2: Jane"]
    P2 --> D3["Doc 3: Bob"]
    P3 --> D4["Doc 4: Alice"]
```

**Key Points:**
- **Partition Key** determines how data is distributed across physical partitions
- Queries filtering on partition key are **efficient** (single-partition query)
- Queries without partition key filter are **cross-partition** (fan-out, expensive)
- Choose a partition key with **high cardinality** and **even distribution**

```sql
-- Efficient: Single-partition query (includes partition key)
SELECT * FROM c WHERE c.dept = "Engineering" AND c.salary > 70000

-- Expensive: Cross-partition query (no partition key filter)
SELECT * FROM c WHERE c.salary > 70000
```

**Good partition key choices:** `userId`, `tenantId`, `region`
**Bad partition key choices:** `status` (low cardinality), `createdDate` (hot partition)

---

## 13. NoSQL Design Patterns

### Q39: How do you model relationships in NoSQL (MongoDB)?

**Answer:**

```mermaid
flowchart TB
    REL["Relationship Modeling"] --> EMB["Embedding<br/>(Denormalization)"]
    REL --> REF["Referencing<br/>(Normalization)"]

    EMB --> EMB1["1:1 → Embed always"]
    EMB --> EMB2["1:Few → Embed"]
    EMB --> EMB3["1:Many → Embed if bounded"]

    REF --> REF1["1:Many → Reference if unbounded"]
    REF --> REF2["Many:Many → Reference"]
```

```javascript
// EMBEDDING (1:Few) - Address inside User
{
    _id: ObjectId("..."),
    name: "John Doe",
    addresses: [
        { type: "home", city: "NYC", zip: "10001" },
        { type: "work", city: "SF", zip: "94105" }
    ]
}

// REFERENCING (1:Many, unbounded) - Orders reference User
// User document
{
    _id: ObjectId("user1"),
    name: "John Doe"
}
// Order documents
{
    _id: ObjectId("order1"),
    user_id: ObjectId("user1"),    // Reference
    total: 150.00,
    items: [...]
}

// HYBRID - Embed summary, reference details
{
    _id: ObjectId("user1"),
    name: "John Doe",
    recent_orders: [               // Embedded summary (last 5)
        { order_id: "order1", total: 150.00, date: "2024-01-15" }
    ],
    order_count: 42                // Denormalized count
}
```

**Rule of Thumb:**
- **Embed** when data is read together and doesn't grow unboundedly
- **Reference** when data is large, changes independently, or is shared

---

### Q40: What is the Bucket Pattern in NoSQL?

**Answer:** Group related data into fixed-size "buckets" to reduce document count and improve query performance.

```javascript
// WITHOUT Bucket Pattern: One document per sensor reading (millions of docs!)
{ sensor_id: "S1", timestamp: "2024-01-01T00:00:00", temp: 22.5 }
{ sensor_id: "S1", timestamp: "2024-01-01T00:01:00", temp: 22.6 }
// ... millions more

// WITH Bucket Pattern: One document per hour
{
    sensor_id: "S1",
    date: "2024-01-01",
    hour: 0,
    readings: [
        { minute: 0, temp: 22.5 },
        { minute: 1, temp: 22.6 },
        // ... up to 60 readings
    ],
    count: 60,
    avg_temp: 22.55,
    min_temp: 22.1,
    max_temp: 23.0
}
```

---

## 14. SQL vs NoSQL Comparison

### Q41: When should you choose SQL vs NoSQL?

**Answer:**

```mermaid
flowchart TD
    START["Choose Database"] --> Q1{"Data is highly<br/>structured?"}
    Q1 -->|Yes| Q2{"Need complex<br/>JOINs?"}
    Q1 -->|No| NOSQL["NoSQL"]
    Q2 -->|Yes| SQL["SQL"]
    Q2 -->|No| Q3{"Need ACID<br/>transactions?"}
    Q3 -->|Yes| SQL
    Q3 -->|No| Q4{"Need horizontal<br/>scaling?"}
    Q4 -->|Yes| NOSQL
    Q4 -->|No| Q5{"Schema changes<br/>frequently?"}
    Q5 -->|Yes| NOSQL
    Q5 -->|No| SQL
```

| Criteria | SQL | NoSQL |
|---|---|---|
| **Schema** | Fixed, predefined | Flexible, dynamic |
| **Scaling** | Vertical (scale up) | Horizontal (scale out) |
| **Transactions** | Strong ACID | BASE / eventual consistency |
| **Relationships** | Excellent (JOINs) | Limited (embedding/referencing) |
| **Query Language** | Standardized SQL | Database-specific |
| **Best For** | Banking, ERP, CRM | IoT, social media, real-time apps |
| **Examples** | MySQL, PostgreSQL, SQL Server, Oracle | MongoDB, Cassandra, Redis, DynamoDB |

---

## 15. Scenario-Based Questions

### Q42: Write a query to find the second highest salary.

**Answer:**

```sql
-- Method 1: Using LIMIT + OFFSET
SELECT DISTINCT salary
FROM employees
ORDER BY salary DESC
LIMIT 1 OFFSET 1;

-- Method 2: Using subquery
SELECT MAX(salary) AS second_highest
FROM employees
WHERE salary < (SELECT MAX(salary) FROM employees);

-- Method 3: Using DENSE_RANK
SELECT salary
FROM (
    SELECT salary, DENSE_RANK() OVER (ORDER BY salary DESC) AS rnk
    FROM employees
) ranked
WHERE rnk = 2;

-- Method 4: Find Nth highest (generalized)
-- For Nth highest, change OFFSET to N-1 or rnk = N
```

---

### Q43: Write a query to find employees who earn more than their manager.

**Answer:**

```sql
SELECT e.name AS employee, e.salary AS emp_salary,
       m.name AS manager, m.salary AS mgr_salary
FROM employees e
JOIN employees m ON e.manager_id = m.emp_id
WHERE e.salary > m.salary;
```

---

### Q44: Write a query to find customers who placed orders in every month of 2024.

**Answer:**

```sql
SELECT c.name
FROM customers c
JOIN orders o ON c.customer_id = o.customer_id
WHERE YEAR(o.order_date) = 2024
GROUP BY c.customer_id, c.name
HAVING COUNT(DISTINCT MONTH(o.order_date)) = 12;
```

---

### Q45: Write a query to pivot data — show monthly sales as columns.

**Answer:**

```sql
-- Using CASE (works in all databases)
SELECT
    product_id,
    SUM(CASE WHEN MONTH(order_date) = 1 THEN total_amount ELSE 0 END) AS Jan,
    SUM(CASE WHEN MONTH(order_date) = 2 THEN total_amount ELSE 0 END) AS Feb,
    SUM(CASE WHEN MONTH(order_date) = 3 THEN total_amount ELSE 0 END) AS Mar,
    SUM(CASE WHEN MONTH(order_date) = 4 THEN total_amount ELSE 0 END) AS Apr
    -- ... continue for all months
FROM orders
WHERE YEAR(order_date) = 2024
GROUP BY product_id;

-- Using PIVOT (SQL Server)
SELECT *
FROM (
    SELECT product_id, MONTH(order_date) AS month, total_amount
    FROM orders
    WHERE YEAR(order_date) = 2024
) src
PIVOT (
    SUM(total_amount)
    FOR month IN ([1], [2], [3], [4], [5], [6], [7], [8], [9], [10], [11], [12])
) pvt;
```

---

### Q46: Design a MongoDB schema for an e-commerce application.

**Answer:**

```mermaid
flowchart TB
    subgraph "MongoDB Collections"
        U["users<br/>{name, email, addresses[]}"]
        P["products<br/>{name, price, category,<br/>reviews[], inventory}"]
        O["orders<br/>{user_id, items[],<br/>shipping, payment, status}"]
        C["carts<br/>{user_id, items[],<br/>updated_at} (TTL)"]
    end
    U --> O
    U --> C
    P --> O
    P --> C
```

```javascript
// Users Collection
{
    _id: ObjectId("..."),
    name: "John Doe",
    email: "john@example.com",
    password_hash: "...",
    addresses: [
        { label: "Home", street: "123 Main St", city: "NYC", zip: "10001", default: true }
    ],
    created_at: ISODate("2024-01-01")
}

// Products Collection
{
    _id: ObjectId("..."),
    name: "Wireless Headphones",
    price: 79.99,
    category: "Electronics",
    brand: "AudioTech",
    inventory: 150,
    ratings: { avg: 4.5, count: 230 },   // Denormalized summary
    attributes: { color: "Black", wireless: true, battery_hours: 20 }
}

// Orders Collection (Embed items for fast reads)
{
    _id: ObjectId("..."),
    user_id: ObjectId("..."),
    status: "delivered",
    items: [
        {
            product_id: ObjectId("..."),
            name: "Wireless Headphones",    // Denormalized for display
            price: 79.99,
            quantity: 1
        }
    ],
    subtotal: 79.99,
    tax: 6.40,
    total: 86.39,
    shipping_address: { street: "123 Main St", city: "NYC", zip: "10001" },
    payment: { method: "credit_card", last4: "4242", status: "captured" },
    ordered_at: ISODate("2024-06-15"),
    delivered_at: ISODate("2024-06-18")
}
```

---

### Q47: Write a MongoDB query to find the most popular product (most ordered).

**Answer:**

```javascript
db.orders.aggregate([
    { $unwind: "$items" },
    { $group: {
        _id: "$items.product_id",
        product_name: { $first: "$items.name" },
        total_ordered: { $sum: "$items.quantity" },
        order_count: { $sum: 1 }
    }},
    { $sort: { total_ordered: -1 } },
    { $limit: 5 }
]);
```

---

### Q48: Explain Sharding in NoSQL.

**Answer:**

```mermaid
flowchart TB
    APP["Application"] --> ROUTER["Query Router<br/>(mongos)"]
    ROUTER --> S1["Shard 1<br/>Users A-H"]
    ROUTER --> S2["Shard 2<br/>Users I-P"]
    ROUTER --> S3["Shard 3<br/>Users Q-Z"]

    CONFIG["Config Servers<br/>Metadata"] --> ROUTER
```

**Sharding** distributes data across multiple servers (shards) to handle large datasets and high throughput.

| Sharding Strategy | How It Works | Pros | Cons |
|---|---|---|---|
| **Range-based** | Data split by key ranges (A-H, I-P, Q-Z) | Efficient range queries | Uneven distribution possible |
| **Hash-based** | Hash of shard key determines shard | Even distribution | Range queries hit all shards |
| **Zone/Tag-based** | Data assigned to specific zones | Geographic locality | Complex setup |

---

### Q49: What is Replication and how does it differ from Sharding?

**Answer:**

```mermaid
flowchart TB
    subgraph "Replication (High Availability)"
        PRIMARY["Primary<br/>(Read + Write)"] --> SEC1["Secondary 1<br/>(Read only)"]
        PRIMARY --> SEC2["Secondary 2<br/>(Read only)"]
        PRIMARY --> SEC3["Secondary 3<br/>(Read only)"]
    end

    subgraph "Sharding (Horizontal Scaling)"
        S1["Shard 1<br/>Data A-H"]
        S2["Shard 2<br/>Data I-P"]
        S3["Shard 3<br/>Data Q-Z"]
    end
```

| Feature | Replication | Sharding |
|---|---|---|
| **Purpose** | High availability & fault tolerance | Horizontal scaling |
| **Data** | Same data on all nodes | Different data on each shard |
| **Reads** | Can distribute across replicas | Routed to correct shard |
| **Writes** | Only to primary | To the owning shard |
| **Failure** | Automatic failover | Shard failure = partial data loss |

---

### Q50: Quick-Fire Comparison Table

| Feature | MySQL | PostgreSQL | MongoDB | Cassandra | Redis | Cosmos DB |
|---|---|---|---|---|---|---|
| **Type** | RDBMS | RDBMS | Document | Column-Family | Key-Value | Multi-model |
| **Schema** | Fixed | Fixed | Flexible | Flexible | Schema-less | Flexible |
| **Scaling** | Vertical | Vertical | Horizontal | Horizontal | Horizontal | Horizontal |
| **Consistency** | Strong | Strong | Tunable | Tunable | Strong | Tunable (5 levels) |
| **Best For** | Web apps | Complex queries | General purpose | Write-heavy | Caching | Global distribution |
| **Query** | SQL | SQL | MQL | CQL | Commands | SQL API / others |
| **License** | Open Source | Open Source | SSPL | Open Source | Open Source | Proprietary (Azure) |

---

## Cheat Sheet: SQL Query Order of Execution

```mermaid
flowchart TD
    A["1. FROM / JOIN"] --> B["2. WHERE"]
    B --> C["3. GROUP BY"]
    C --> D["4. HAVING"]
    D --> E["5. SELECT"]
    E --> F["6. DISTINCT"]
    F --> G["7. ORDER BY"]
    G --> H["8. LIMIT / OFFSET"]

    style A fill:#e3f2fd
    style B fill:#e8f5e9
    style C fill:#fff3e0
    style D fill:#fce4ec
    style E fill:#f3e5f5
    style F fill:#e0f7fa
    style G fill:#fff9c4
    style H fill:#f1f8e9
```

---

## Cheat Sheet: MongoDB Aggregation Stages

```mermaid
flowchart LR
    M["$match"] --> G["$group"]
    G --> P["$project"]
    P --> S["$sort"]
    S --> L["$limit/$skip"]
    L --> LK["$lookup"]
    LK --> U["$unwind"]
    U --> O["$out/$merge"]
```

| Stage | Purpose | SQL Equivalent |
|---|---|---|
| `$match` | Filter documents | `WHERE` |
| `$group` | Group and aggregate | `GROUP BY` |
| `$project` | Shape/rename fields | `SELECT` |
| `$sort` | Order results | `ORDER BY` |
| `$limit` / `$skip` | Pagination | `LIMIT` / `OFFSET` |
| `$lookup` | Join collections | `JOIN` |
| `$unwind` | Flatten arrays | Lateral join |
| `$out` / `$merge` | Write results | `INSERT INTO ... SELECT` |

---

> **Study Tip:** Practice these queries on real databases. Use [SQLFiddle](http://sqlfiddle.com), [DB Fiddle](https://www.db-fiddle.com/), or [MongoDB Playground](https://mongoplayground.net/) for hands-on practice.

---

*Created for interview preparation — covers easy to medium difficulty, most frequently asked questions.*
