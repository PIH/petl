# SQL performance and database engines

What we have learned about writing ETL SQL that runs fast and gives the same answer on every database
engine, and about comparing engines with the PETL jobs themselves. It started with moving from MySQL 5.6
to 8.4, and is kept up to date as we learn more.

## Which file to read

| You are | Read |
|---------|------|
| Writing or changing ETL SQL (person or agent) | [sql-patterns.md](sql-patterns.md): the rules, with an index at the top |
| Choosing a MySQL version, or configuring a server | [engine-comparison-mysql-5.6-vs-8.4.md](engine-comparison-mysql-5.6-vs-8.4.md) |
| Testing another engine (a newer MySQL, MariaDB, ...) | [evaluating-an-engine.md](evaluating-an-engine.md) |
| Comparing ETLs on MySQL 5.6 and 8.4 across sites (making the copies, running, reading) | [comparing-mysql-versions.md](comparing-mysql-versions.md) |

## For agents working in an ETL repo

Before writing or changing SQL, read the index in [sql-patterns.md](sql-patterns.md) and check the SQL
against each rule's "How to find it". When a change follows or fixes a rule, cite its ID (for example
"P7") in the commit message or a comment.

## Keeping it up to date

- A new rule takes the next free ID (`P11`, `P12`, ...) and has every field the others have. Add it in
  the same change as the fix that taught it, where you can.
- IDs are never renumbered or reused. A rule that turns out to be wrong stays, marked "withdrawn",
  with the reason.
- A new comparison run adds a row to its comparison's results table. The run's own files (per job and
  per statement) are kept internally, not here: they come from real site databases.

## If this folder moves

The rule IDs stay the same. Update the link in each ETL repo's `AGENTS.md` and `README.md`, and leave
a one-line README here saying where it went.
