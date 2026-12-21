# SQL patterns for ETL jobs

Rules for writing ETL SQL that is fast and gives the same answer on every engine. Each was found by
running the same PETL jobs on MySQL 5.6 and 8.4 against copies of the same database and comparing the
results and timings ([engine comparison](engine-comparison-mysql-5.6-vs-8.4.md)).

Three kinds of rule:

- **Same answer:** SQL whose result depends on the order the engine happens to read rows in. It can
  give different results on another engine, another version, or after the table statistics change.
- **Speed:** SQL that one engine runs far more slowly than it needs to.
- **Runs:** SQL that MySQL refuses with an error, often first written while applying another rule.

When to apply them: follow the same-answer rules everywhere. Apply a speed rule where a job is slow,
and above all where it is slower on 8.4 than on 5.6. Keep each change as small as the fix allows. Where
logic is shared, such as how a patient's EMR ID or a user's name is chosen, call the shared function
or procedure. Don't copy its query into each job: one definition is easier to read and to fix than
dozens of copies, and that is worth more than the speed gained by copying
([P6](#p6-group-once-instead-of-looking-up-per-row)).

Two terms used below: a **derived table** is a `SELECT` used in place of a table, in brackets with an
alias (`join (select …) x`). A **correlated subquery** is a `SELECT` inside another statement that refers
to the outer row (`where i.patient_id = p.patient_id`), so it runs once for each outer row.

## Index

Each rule's "How to find it" gives a `grep -rniE` pattern to run over the SQL, where one exists. A hit
is a place to look, not proof of a problem.

| ID | Kind | Rule | Pattern |
|----|------|------|---------|
| [P1](#p1-number-rows-in-a-stated-order) | Same answer | `INSERT … SELECT` into a table with an auto-increment id: give the SELECT an `ORDER BY` | yes |
| [P2](#p2-order-every-group_concat-and-break-limit-1-ties) | Same answer | Give every `GROUP_CONCAT` an `ORDER BY`; end a `LIMIT 1` pick's `ORDER BY` with the row id | yes |
| [P3](#p3-dont-pick-a-row-with-an-ordered-derived-table) | Same answer | Don't pick "the first row per group" with `ORDER BY` inside a derived table | by eye |
| [P4](#p4-no-subquery-in-a-join-condition) | Speed | No subquery in a join condition: find each row's match into an indexed temporary table first | yes |
| [P5](#p5-join-to-a-grouped-derived-table-instead-of-in-select-max) | Speed | `col IN (SELECT max(…) … GROUP BY …)`: join to a derived table instead | yes |
| [P6](#p6-group-once-instead-of-looking-up-per-row) | Speed | Group once instead of looking something up for each row; call shared lookup functions once per key, not copied into jobs | yes |
| [P7](#p7-lookups-in-variables-not-function-calls-in-in-lists-or-joins) | Speed | Put lookups in variables, not function calls in an `IN (…)` list or a join condition | yes |
| [P8](#p8-declare-lookup-functions-deterministic) | Speed | Declare lookup functions `DETERMINISTIC` | yes |
| [P9](#p9-index-a-temporary-table-on-the-columns-updates-join-on) | Speed | Index a temporary table on the columns that `UPDATE … JOIN` statements join on | by eye |
| [P10](#p10-make-an-update-with-a-join-match-one-row) | Same answer | An `UPDATE … JOIN` should match at most one row per target row | by eye |
| [P11](#p11-number-rows-without-session-variables) | Same answer | Number rows within a group by counting earlier rows, not with `@var := …` in a SELECT | yes |
| [P12](#p12-read-a-temporary-table-once-per-statement) | Runs | A statement may read a temporary table only once, subqueries included: split it, or copy the table | by eye |

The SQL in the examples is shortened from the real fixes; each rule's evidence line links them.

---

## P1: Number rows in a stated order

**Rule:** When an `INSERT … SELECT` fills a table with an auto-increment id, give the SELECT an
`ORDER BY` that settles every row's place (end it with a unique column).

```sql
-- Before: ids follow whatever order the engine reads rows in
insert into temp_status (patient_program_id, patient_state_id, ...)
select pp.patient_program_id, ps.patient_state_id, ...
from patient_program pp
left join patient_state ps on ps.patient_program_id = pp.patient_program_id;

-- After
insert into temp_status (patient_program_id, patient_state_id, ...)
select pp.patient_program_id, ps.patient_state_id, ...
from patient_program pp
left join patient_state ps on ps.patient_program_id = pp.patient_program_id
order by pp.patient_program_id, ps.patient_state_id;
```

**Why:** without `ORDER BY`, rows arrive in the order the chosen plan reads them. 5.6 and 8.4 often
choose different plans for the same query, so the same row gets a different id. Any later step that
uses the id (a "first" or "latest" row, a join on it) then gives different results.

**Measured effect:** a different result, not a different time. `mch_status` and `tb_lab_results` gave
different results on the two engines, and the same after the fix. `data_warnings` and `hiv_patient` were
fixed the same way before any difference showed.

**How to find it:** `grep -niE 'auto_increment'` for tables with generated ids, then check that every
`INSERT … SELECT` into each of them has an `ORDER BY`.

**Evidence:** zl-etl
[448d537](https://github.com/PIH/zl-etl/commit/448d5377e4c9a62543a4126d9dc49d3cd9a46e33),
[5ad6aad](https://github.com/PIH/zl-etl/commit/5ad6aad81830e152279c19b4aea012a357af6304),
[8de9cfc](https://github.com/PIH/zl-etl/commit/8de9cfcec9876cba99dde0eafa8db990f7df7bc2);
liberia-etl [dcd1aaf](https://github.com/PIH/liberia-etl/commit/dcd1aaf41c25a5f6ee67d33072b84ea2c29de2c6).

## P2: Order every GROUP_CONCAT, and break LIMIT 1 ties

**Rule:** Give every `GROUP_CONCAT` its own `ORDER BY`. When `ORDER BY … LIMIT 1` picks one row, end
the `ORDER BY` with the row's id, so two rows can never tie.

```sql
-- Before
GROUP_CONCAT(value_coded)
... order by preferred desc, date_created desc limit 1

-- After
GROUP_CONCAT(value_coded ORDER BY obs_id)
... order by preferred desc, date_created desc, person_address_id desc limit 1
```

**Why:** `GROUP_CONCAT` joins values in the order they are read, and `LIMIT 1` with a tie returns
whichever tied row comes first. Both depend on the plan, which differs between engines.

**Measured effect:** a different result, not a different time: the text of concatenated values, and
which address, name or identifier a patient gets when two have the same date.

**How to find it:** `grep -niE 'group_concat\('` and check each has `order by` inside it.
`grep -niE 'limit 1'` (many hits) and check that each has an `ORDER BY` that ends with a unique column: a
`LIMIT 1` with no `ORDER BY` at all is the same problem.

**Evidence:** pihemr [#817](https://github.com/PIH/pihemr/pull/817)
([1ad9f36](https://github.com/PIH/pihemr/commit/1ad9f36503b32085a7a522ba179c7290c6dc9901)); zl-etl
[193f462](https://github.com/PIH/zl-etl/commit/193f4621dacea79a9d2dd5d2e83f9ff6212fe9ba),
[b081bf4](https://github.com/PIH/zl-etl/commit/b081bf4dffb51b7b61b446507a488c8ed697fbd5).

## P3: Don't pick a row with an ordered derived table

**Rule:** To pick one row per patient (the first, the latest), use `ORDER BY … LIMIT 1` with the row id
last ([P2](#p2-order-every-group_concat-and-break-limit-1-ties)), or a grouped `min`/`max` of the id.
Never sort inside a derived table and rely on `GROUP BY` or a join keeping the first row. Then follow
[P4](#p4-no-subquery-in-a-join-condition) for where to put that subquery.

```sql
-- Before: works on 5.6 only
update temp_patient p
inner join (select i.patient_id, i.identifier
            from patient_identifier i
            where i.voided = 0 and ...
            order by i.date_created asc) dos on p.patient_id = dos.patient_id
set p.dossier_num = dos.identifier;

-- After (see P4 for the faster form)
... (select i.patient_identifier_id from patient_identifier i
     where i.patient_id = p.patient_id and i.voided = 0 and ...
     order by i.date_created asc, i.patient_identifier_id asc limit 1) ...
```

**Why:** in SQL a derived table has no order. 5.6 kept it as an ordered temporary table, and its loose
`GROUP BY` and joins then happened to see the first row first. From 5.7 on, MySQL merges the derived
table into the outer query and drops its `ORDER BY`, so any matching row can win.

**Measured effect:** a different result. `hiv_patient` (first ART order, latest transfer-out program)
and `vaccinations_anc` (earliest dossier number and EMR ID) differed on 8.4, and were the same after
the fix.

**How to find it:** no reliable pattern. Look for a derived table `(SELECT … ORDER BY …) x` that is then
grouped, or joined in an `UPDATE`.

**Evidence:** zl-etl
[5ad6aad](https://github.com/PIH/zl-etl/commit/5ad6aad81830e152279c19b4aea012a357af6304).

## P4: No subquery in a join condition

**Rule:** Don't put a correlated subquery in a join's `ON` condition. Find each row's match into an
indexed temporary table first, then join to that.

```sql
-- Before: the subquery runs for every pair of rows the join considers
update temp_patient p
inner join patient_identifier dos on dos.patient_identifier_id =
    (select i.patient_identifier_id from patient_identifier i
     where i.patient_id = p.patient_id and ...
     order by i.date_created, i.patient_identifier_id limit 1)
set p.dossier_num = dos.identifier;

-- After: once per patient, then a plain join
create temporary table temp_first_identifier (patient_id int, dossier_id int, index (patient_id));
insert into temp_first_identifier (patient_id, dossier_id)
select p.patient_id,
       (select i.patient_identifier_id from patient_identifier i
        where i.patient_id = p.patient_id and ...
        order by i.date_created, i.patient_identifier_id limit 1)
from temp_patient p;

update temp_patient p
inner join temp_first_identifier f on f.patient_id = p.patient_id
inner join patient_identifier dos on dos.patient_identifier_id = f.dossier_id
set p.dossier_num = dos.identifier;
```

**Why:** both engines run a subquery in a join condition once for each pair of rows they try, not once
per patient.

**Measured effect:** on a synthetic test, 56 s → 0.05 s on 5.6 and 43 s → 0.03 s on 8.4, with the same
results. On real data `hiv_patient` spent over 40 minutes on one such statement on 5.6.
`hiv_dispensing`'s INH statements ran within the job's 20 minutes on 5.6 while their subqueries called
`concept_from_mapping()`. Once those calls were moved into variables
([P7](#p7-lookups-in-variables-not-function-calls-in-in-lists-or-joins)), one ran for over 10 hours
without finishing. We didn't capture its plan; the processlist showed it in "Creating sort index".
With P4 applied and the variables kept, the whole job took 1718 s on 5.6 and 925 s on 8.4.

**How to find it:** `grep -rniE '(on|and) [a-z_.]+ *= *(\(select|$)'`. The subquery often starts on the next
line, hence the `$`; expect many hits, most of them harmless. A subquery that doesn't refer to the outer
rows (a lookup by uuid) is fine.

**Evidence:** zl-etl
[909b5b8](https://github.com/PIH/zl-etl/commit/909b5b807fdd7f07083bd0958bd6c15bcc851a9d),
[6d4c807](https://github.com/PIH/zl-etl/commit/6d4c8072ae0e79fea60e56f82b32dc72fba1a818) (the hang followed
[2b38918](https://github.com/PIH/zl-etl/commit/2b38918f63138aaca93bd64eddd4ceb2d29e2a13); with
[P12](#p12-read-a-temporary-table-once-per-statement)'s fix,
[75e99da](https://github.com/PIH/zl-etl/commit/75e99dad14943d4b5b6c68c6eb9154c56ba35d1c)),
[52a22ac](https://github.com/PIH/zl-etl/commit/52a22acb506c2556d672d06c1db837e60a46a563) (the same
shape in `mch_delivery`).

## P5: Join to a grouped derived table instead of IN (SELECT max)

**Rule:** Replace `col IN (SELECT max(…) … GROUP BY …)` with a join to the grouped query as a derived
table.

```sql
-- Before
from obs o
where o.encounter_id in (select max(encounter_id) from encounter
                         where encounter_type = @mch_encounter and voided = 0
                         group by patient_id)

-- After
from obs o
inner join (select max(encounter_id) as encounter_id from encounter
            where encounter_type = @mch_encounter and voided = 0
            group by patient_id) latest on latest.encounter_id = o.encounter_id
```

**Why:** MySQL can't turn an `IN` subquery that has `GROUP BY` into a semijoin, its fastest strategy
for `IN`. 8.4 chose to run it as a dependent subquery, grouping all the encounters again for each `obs`
row. The derived table is grouped once, on every engine.

**Measured effect:** `mch_pregnancy`: 516 s on 8.4 for that statement; seconds after the fix.

**How to find it:** `grep -niE 'in *\( *select +(max|min)\('`. The subquery often starts on the next
line, so also check each `in (` at the end of a line.

**Evidence:** zl-etl
[fd3dcc0](https://github.com/PIH/zl-etl/commit/fd3dcc02afac56e64ed9532caef6c459bbb64402).

## P6: Group once instead of looking up per row

**Rule:** When every row of a temporary table needs a value from a big table (`encounter`, `obs`), get
all the values in one grouped pass and join to it, rather than running a subquery or a lookup function
into the big table for each row. If several steps need the same slice of a big table, copy that slice
once into an indexed temporary table. A per-row lookup into a small, indexed temporary table (as in P4's
"After") is fine.

```sql
-- Before: a subquery per patient
update temp_patient t
set patient_registration_date =
    (select min(date(encounter_datetime)) from encounter e
     where e.patient_id = t.patient_id and e.voided = 0 and e.encounter_type = @regEncId);

-- After: one grouped pass. Unlike the subquery, the join leaves patients with no match unchanged
-- rather than setting them to NULL: initialise the column first if that matters.
update temp_patient t
inner join (select patient_id, min(encounter_datetime) as first_datetime
            from encounter
            where voided = 0 and encounter_type = @regEncId
            group by patient_id) r on r.patient_id = t.patient_id
set t.patient_registration_date = date(r.first_datetime);

-- One slice of obs, read once and indexed for the steps that follow
create temporary table temp_weight_obs
select person_id, encounter_id, obs_id, date_created, value_numeric
from obs where voided = 0 and concept_id = @weight_kg;
create index temp_weight_obs_ei on temp_weight_obs (encounter_id, date_created, obs_id);
```

**Why:** a lookup per row does the same index search thousands of times. Both engines pay for that,
and 8.4 pays more: it uses more CPU per row, and with its default `innodb_flush_method=O_DIRECT` every
read that misses the buffer pool goes to disk
([engine comparison](engine-comparison-mysql-5.6-vs-8.4.md#server-settings)).

**Measured effect:** in `hiv_patient` (5.6 / 8.4):
- registration date and user entered: 85.6 s / 161.2 s → 10.0 s / 4.0 s;
- last pickup: 40.1 s / 165.2 s → 5.8 s / 7.0 s;
- weight: 144 s / 56 s → 26 s / 22 s;
- height: 64 s / 28 s → 9 s / 6 s;
- the whole job: 1083 s / 937 s → 754 s / 469 s from these fixes, with the same result. On 8.4,
  reading through the file cache (`innodb_flush_method=fsync`) then took it to 335 s.

**Shared lookup functions:** for a value that a shared lookup function gives, such as `zlemr()`,
`patient_identifier()`, `provider()`, `username()`, `person_name_of_user()`, `unknown_patient()` or
`loc_registered()`, call the function once per distinct key and join to the result. Call it on a
small indexed table of the job's patients, users or providers, not on every row of a big table. Don't
copy the function's query into the job instead.

```sql
create temporary table temp_emrids (patient_id int primary key, emr_id varchar(50));
insert into temp_emrids (patient_id) select distinct patient_id from temp_encounter;
update temp_emrids set emr_id = zlemr(patient_id);
update temp_encounter t inner join temp_emrids i on i.patient_id = t.patient_id set t.emr_id = i.emr_id;
```

A copied query is faster. Each function call is a separate statement, which MySQL plans and runs on its
own. On a synthetic test of 50,000 patients:
- `zlemr()` once per patient took 5.4 s on 5.6 and 2.7 s on 8.4;
- the copied query took 0.8 s and 0.64 s;
- `zlemr()` on every row of four encounters per patient took 20.7 s and 10.3 s.

A copy of the selection rule in every job is harder to read and to fix, though. Set-based shared
procedures, which would keep one definition and most of the speed, are proposed in
[UHM-9715](https://pihemr.atlassian.net/browse/UHM-9715).

**How to find it:** `grep -rniE 'set [a-z_.]+ *= *\(select'` (an `UPDATE` with a subquery per row; fine
when it reads a small indexed table). Also
look for lookup functions such as `OBS_VALUE_NUMERIC(t.encounter_id, …)` called in an `UPDATE`'s `SET`.

**Evidence:** zl-etl
[e0cbc0b](https://github.com/PIH/zl-etl/commit/e0cbc0bac313b6b5e9cba6dc23b537a77dc5c909),
[17f4653](https://github.com/PIH/zl-etl/commit/17f46535c5701eeaabe98af4ec37cc9d17b65857).

## P7: Lookups in variables, not function calls in IN lists or joins

**Rule:** Set each looked-up id (concept, encounter type, program, ...) in a variable before the statement
that uses it, and use the variable in the statement. Don't call the lookup function inside an `IN (…)`
list or a join condition. This holds for a single `col = f()` too, and for SQL written to follow another rule: a rewrite for
[P10](#p10-make-an-update-with-a-join-match-one-row) that joins to a grouped table on `concept_id = f()`
is slow on 8.4.

```sql
-- Before: an IN list
and o.concept_id in (concept_from_mapping('CIEL','160578'), concept_from_mapping('CIEL','160579'))

-- After
set @key_popn_msm = concept_from_mapping('CIEL','160578');
set @key_popn_sw  = concept_from_mapping('CIEL','160579');
...
and o.concept_id in (@key_popn_msm, @key_popn_sw)

-- Before: a join condition
update temp_consult t
inner join temp_obs_latest l on l.encounter_id = t.encounter_id and l.concept_id = concept_from_mapping('PIH','11724')
inner join temp_obs o on o.obs_id = l.obs_id
set asthma_medicate = if(o.value_coded = @yes, 1, if(o.value_coded = @no, 0, null));

-- After
set @asthma_medicate = concept_from_mapping('PIH','11724');
update temp_consult t
inner join temp_obs_latest l on l.encounter_id = t.encounter_id and l.concept_id = @asthma_medicate
inner join temp_obs o on o.obs_id = l.obs_id
set asthma_medicate = if(o.value_coded = @yes, 1, if(o.value_coded = @no, 0, null));
```

**Why:** not fully known. With function calls in an `IN` list, 8.4 appeared to read every obs of the
encounters and filter them afterwards. With a call in the join condition of an `UPDATE … JOIN`, each
statement took over ten times as long on 8.4 as on 5.6, though the function is `DETERMINISTIC` and its
arguments are constants ([P8](#p8-declare-lookup-functions-deterministic)). We couldn't confirm the plans,
because 8.4's `EXPLAIN` is unreliable for these shapes, and a simple synthetic `SELECT` used the index.
Variables are plain values, so both engines can use the index on them.

**Measured effect:**
- `hiv_patient`'s key-population statement: 3.6 s → 0.07 s on 8.4 and 1.7 s → 0.17 s on 5.6, the same
  rows. The same change also put an `ENCOUNTER_TYPE()` call in a variable.
- `covid_lab_test`'s slowest statement: 12 s → 0.35 s on 8.4.
- ces-etl's `encuentro_consulta_staging`, after its P10 rewrite: 74 `UPDATE … JOIN` statements with a
  call in the join condition took 59 s on 5.6 and 999 s on 8.4 at one site, most of the job's
  440 s → 1291 s. With the concepts in variables the job took 445 s on 5.6 and 298 s on 8.4, with the
  same rows and checksum as before.
- A subquery in a join condition ([P4](#p4-no-subquery-in-a-join-condition)) can go the other way.
  Moving the lookups in `hiv_dispensing`'s INH statement into variables turned it from part of a
  20-minute job into one that hadn't finished after 10 hours on 5.6. A subquery in a join condition
  has no good plan to count on, so a small change can tip it into a bad one. The fix is P4, keeping
  the variables. When applying P7
  inside such a subquery, apply P4 in the same change.

**How to find it:**
- `IN` lists: `grep -rniE '\bin *\( *[a-z_]+\('` (matches `IN (f(…), …)`).
- Any other call: `grep -rniE "= *[a-z_]+\( *['\"]" | grep -viE ':[0-9]+: *set @'` (matches `= f('…')`
  outside a `set @var = …` line). Hits in an `IN` list or a join condition are lookups to move into a
  variable. A call with constant arguments elsewhere, such as in a `WHERE` clause, is worth moving too,
  but only when the job is slow.

**Evidence:** zl-etl
[9866de9](https://github.com/PIH/zl-etl/commit/9866de9b6decd8b5c151549fe5b66266a8b87db4),
[08e87db](https://github.com/PIH/zl-etl/commit/08e87dbce2000f17588d3ae616f840977294fe70); ces-etl
[PIH/ces-etl#161](https://github.com/PIH/ces-etl/pull/161) (19cbe01).

## P8: Declare lookup functions DETERMINISTIC

**Rule:** A stored function that returns the same value for the same arguments (a concept, an
encounter type, a name lookup) must be declared `DETERMINISTIC`.

```sql
create function concept_from_mapping(_source varchar(50), _code varchar(255))
returns int
deterministic
begin
  ...
end
```

**Why:** in `where concept_id = f('PIH','…')`, a `DETERMINISTIC` function with constant arguments is
called a few times and the index is used. Without it, MySQL calls the function once for every row it
examines and can't use the index. One exception: a single-table `UPDATE` or `DELETE … WHERE col = f()`
calls it once per matched row, still using the index. 5.6 and 8.4 behave the same here. `DETERMINISTIC`
is not enough in a join condition: there 8.4 was far slower even with it, so put lookups in variables
([P7](#p7-lookups-in-variables-not-function-calls-in-in-lists-or-joins)). Also, 8.4's `EXPLAIN` (and
`EXPLAIN ANALYZE`) shows a full scan for `col IN (f(), f())` even when the real run uses the index: time
the statement rather than trust that plan.

**Measured effect:** on a synthetic test, one `SELECT` on a 512,000-row table made 512,000 calls and
took about 3 s without `DETERMINISTIC`. Every function in our ETLs and in pihemr is already declared
`DETERMINISTIC`, so this costs nothing today. The rule keeps it that way.

**How to find it:** `grep -niE -A10 'create function'` and check each has `deterministic`.

**Evidence:** a synthetic test on MySQL 5.6.51 and 8.4.13; no fix was needed.

## P9: Index a temporary table on the columns UPDATEs join on

**Rule:** When `UPDATE … JOIN` statements fill a temporary table, index it on the columns they join
on (usually `encounter_id` or `patient_id`), right after it is filled.

```sql
insert into temp_ED_Triage (patient_id, encounter_id, ...)
select e.patient_id, e.encounter_id, ... from encounter e where ...;
create index temp_ED_Triage_ei on temp_ED_Triage(encounter_id);

update temp_ED_Triage t
join obs o on o.encounter_id = t.encounter_id and o.concept_id = @triage_score
set t.score = o.value_numeric;
```

**Why:** without the index, 8.4 chose to read `obs` first and scan the whole temporary table for each
obs row. 5.6 joined the other way round by chance.

**Measured effect:** `ed_triage` (one site): before the fix, one of these `UPDATE`s took 0.5 s on 5.6
and 30 s on 8.4. The whole job, from two runs (before and after the fix): 18.9 s / 44.3 s, then
27.2 s / 27.1 s, with the same result. Why 5.6 took longer on the second run isn't known.

**How to find it:** for each `create temporary table`, check the columns used in `update … join … on
t.<col>` against its `create index` lines.

**Evidence:** zl-etl
[2ea60f7](https://github.com/PIH/zl-etl/commit/2ea60f7f22ca5f8c248b45c51fae2dc03e67aa70).

## P10: Make an UPDATE with a join match one row

**Rule:** In new SQL, write each `UPDATE … JOIN` so it matches at most one row for each target row:
join to a grouped or picked row ([P3](#p3-dont-pick-a-row-with-an-ordered-derived-table),
[P4](#p4-no-subquery-in-a-join-condition)), not to every matching `obs`.

```sql
-- Before: a patient with two marital-status obs gets one of them, which one is not defined
update temp_patient t join obs o on o.person_id = t.patient_id and o.concept_id = @civil_status
set t.marital_status = concept_name(o.value_coded, @locale);

-- After: the latest entered obs (highest obs_id), picked first
update temp_patient t
join (select person_id, max(obs_id) as obs_id from obs
      where concept_id = @civil_status and voided = 0 group by person_id) l on l.person_id = t.patient_id
join obs o on o.obs_id = l.obs_id
set t.marital_status = concept_name(o.value_coded, @locale);
```

**Why:** when several rows match, MySQL updates the target with one of them and the result depends on
the plan, on any engine.

Keep the lookups in variables, as in the example (`@civil_status`): a rewrite that joins the grouped
table on `concept_id = concept_from_mapping(…)` is slow on 8.4
([P7](#p7-lookups-in-variables-not-function-calls-in-in-lists-or-joins)).

**Measured effect:** none measured yet. zl-etl alone has about 250 statements that join `obs` copies
this way. They are
fixed only where a comparison shows a difference, as `ed_triage` might.

**How to find it:** no reliable pattern. Look for `update … join obs` without a grouped subquery.

**Evidence:** none yet.

## P11: Number rows without session variables

**Rule:** To number rows within a group (1, 2, 3 per patient), count the earlier rows of the group and
add 1. Don't number them with `@var := …` in a `SELECT`.

```sql
-- Before: depends on the order the engine evaluates the expressions and rows
select @r := if(@u = patient_id, @r + 1, 1) as index_asc, patient_id, encounter_id, @u := patient_id
from temp_dispensing, (select @r := 1) r, (select @u := 0) u
order by patient_id, dispense_date, encounter_id;

-- After: the count of the patient's earlier rows, plus 1
create temporary table temp_dispensing_order (index (patient_id, dispense_date, encounter_id))
select patient_id, dispense_date, encounter_id from temp_dispensing;
update temp_dispensing t set index_asc =
    (select count(*) from temp_dispensing_order c
     where c.patient_id = t.patient_id
       and (c.dispense_date < t.dispense_date
            or (c.dispense_date = t.dispense_date and c.encounter_id < t.encounter_id))) + 1;
```

**Why:** MySQL doesn't define the order in which a `SELECT` evaluates its expressions, or whether a
derived table's `ORDER BY` is kept ([P3](#p3-dont-pick-a-row-with-an-ordered-derived-table)). 5.6 gave
every row 1 in some of our jobs; 8.4 gave 1..n. `ROW_NUMBER()` would be the clean answer, but it exists
only from MySQL 8.0, and the SQL has to run on 5.6 too until every site has moved.

**Measured effect:** a different result in the jobs that were fixed, where the numbering differed between
the engines. About a dozen zl-etl jobs still use the old form and compared the same so far: fix them
when you change them, or when a comparison shows a difference.

**How to find it:** `grep -rniE '@[a-z_]+ *:= *(if|case|@)'`

**Evidence:** zl-etl
[ad6643e](https://github.com/PIH/zl-etl/commit/ad6643e622f7aeeca61a5651eb799ed3b521a004),
[2451ce6](https://github.com/PIH/zl-etl/commit/2451ce6948bbe272a93964686a29ec2003b9dcaf).

## P12: Read a temporary table once per statement

**Rule:** A statement may name a temporary table only once, counting its subqueries. When it needs two
reads, split it into two statements, or read a copy of the table
(`create temporary table temp_x2 select * from temp_x`).

```sql
-- Before: temp_obs2 is read in two subqueries of one statement
create temporary table temp_inh_obs (encounter_id int, inh_1_obs_id int, inh_2_obs_id int, index (encounter_id))
select t.encounter_id,
       (select obs_id from temp_obs2 o2 where o2.encounter_id = t.encounter_id and ...
        order by o2.obs_datetime, o2.obs_id limit 1 offset 0) as inh_1_obs_id,
       (select obs_id from temp_obs2 o2 where o2.encounter_id = t.encounter_id and ...
        order by o2.obs_datetime, o2.obs_id limit 1 offset 1) as inh_2_obs_id
from temp_dispensing t;

-- After: one read per statement
create temporary table temp_inh_obs (encounter_id int, inh_1_obs_id int, inh_2_obs_id int, index (encounter_id))
select t.encounter_id,
       (select obs_id from temp_obs2 o2 where o2.encounter_id = t.encounter_id and ...
        order by o2.obs_datetime, o2.obs_id limit 1 offset 0) as inh_1_obs_id,
       null as inh_2_obs_id
from temp_dispensing t;
update temp_inh_obs i set i.inh_2_obs_id =
       (select obs_id from temp_obs2 o2 where o2.encounter_id = i.encounter_id and ...
        order by o2.obs_datetime, o2.obs_id limit 1 offset 1);
```

**Why:** MySQL can't open a `TEMPORARY` table twice in one statement, on 5.6 or 8.4. It stops with
error 1137, "Can't reopen table". This includes a self-join and an `UPDATE` whose subquery reads the
table being updated. Rules that move work into temporary tables (P4, P6, P9, P10, P11) make it easy to
write.

**Measured effect:** the job fails on both engines at the statement, so nothing after it runs.

**How to find it:** by eye: in each statement that names a `temp_` table, check that no table name
appears twice. Before a long run, run the changed job alone on a copy (`compare-engines compare … --jobs=<job>`);
the error shows in minutes.

**Evidence:** zl-etl
[75e99da](https://github.com/PIH/zl-etl/commit/75e99dad14943d4b5b6c68c6eb9154c56ba35d1c), fixing
[6d4c807](https://github.com/PIH/zl-etl/commit/6d4c8072ae0e79fea60e56f82b32dc72fba1a818).
