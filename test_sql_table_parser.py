# -*- coding: utf-8 -*-
"""Tests for sql_table_parser.

Run with Jython:
    java -jar jython-standalone-2.7.4.jar test_sql_table_parser.py
or with CPython 2.7/3.x:
    python3 -m unittest -v test_sql_table_parser
"""

from __future__ import unicode_literals

import unittest

from sql_table_parser import (SQLParseError, extract_table_names,
                              extract_tables)


class TableExtractorTest(unittest.TestCase):
    def check(self, sql, expected):
        """Check the table-name-only API (old behavior)."""
        self.assertEqual(
            extract_table_names(sql), expected,
            "\nSQL: %s" % sql)
        self.assertEqual(
            extract_tables(sql, with_statement=False), expected,
            "\nSQL: %s" % sql)

    def check_refs(self, sql, expected):
        """Check the default (statement_type, table_name) tuple API."""
        self.assertEqual(
            extract_tables(sql), expected,
            "\nSQL: %s" % sql)

    # ------------------------------------------------------------------
    # Basics, identifiers, joins
    # ------------------------------------------------------------------
    def test_empty_and_tableless_queries(self):
        self.check("", [])
        self.check("   -- only a comment\n/* and another */", [])
        self.check("SELECT 1", [])
        self.check("SELECT 1 FROM DUAL", ["DUAL"])
        self.check("SELECT 1 FROM SYS.DUAL", ["SYS.DUAL"])

    def test_simple_select_and_alias(self):
        self.check("SELECT * FROM employees", ["employees"])
        self.check("SELECT e.employee_id FROM hr.employees e", ["hr.employees"])
        self.check("SELECT * FROM hr.employees AS e", ["hr.employees"])
        self.check("SELECT * FROM hr.employees e WHERE e.id = 1", ["hr.employees"])

    def test_catalog_schema_quotes_and_dblink(self):
        self.check(
            "SELECT * FROM cat.sch.tbl",
            ["cat.sch.tbl"])
        self.check(
            'SELECT * FROM "MySchema"."My Table" t',
            ['"MySchema"."My Table"'])
        self.check(
            "SELECT * FROM [dbo].[Order Details] od",
            ["[dbo].[Order Details]"])
        self.check(
            "SELECT * FROM `db`.`orders` o",
            ["`db`.`orders`"])
        self.check(
            "SELECT * FROM hr.employees@prod_db e",
            ["hr.employees@prod_db"])
        self.check(
            "SELECT * FROM hr.employees@prod.world e",
            ["hr.employees@prod.world"])
        self.check(
            "SELECT * FROM #temp t JOIN ##global_temp g ON t.id = g.id",
            ["#temp", "##global_temp"])

    def test_unicode_identifiers(self):
        sql = ("SELECT * FROM r\u00e9el r JOIN \"caf\u00e9\" c ON r.id = c.id "
               "WHERE r.note = '\u8868 FROM fake'")
        self.check(sql, ["r\u00e9el", '"caf\u00e9"'])

    def test_deduplication_preserves_first_spelling_and_text_order(self):
        self.check(
            "SELECT * FROM EMPLOYEES e JOIN employees x ON e.id = x.id",
            ["EMPLOYEES"])
        # Oracle folds unquoted HR.EMP to HR.EMP, matching quoted "HR"."EMP".
        self.check(
            'SELECT * FROM hr.emp e JOIN "HR"."EMP" x ON e.id = x.id',
            ["hr.emp"])
        self.check(
            'SELECT * FROM hr.emp e JOIN "hr"."emp" x ON e.id = x.id',
            ["hr.emp", '"hr"."emp"'])

    def test_join_variants(self):
        sql = """
            SELECT *
            FROM t1
            INNER JOIN t2 ON t1.id = t2.id
            LEFT OUTER JOIN t3 ON t2.id = t3.id
            RIGHT JOIN t4 ON t3.id = t4.id
            FULL OUTER JOIN t5 ON t4.id = t5.id
            CROSS JOIN t6
            NATURAL JOIN t7
            JOIN t8 ON t7.id = t8.id
        """
        self.check(sql, ["t1", "t2", "t3", "t4", "t5", "t6", "t7", "t8"])

    def test_comma_joins(self):
        self.check(
            "SELECT * FROM t1 a, t2 b, t3 c WHERE a.id = b.id",
            ["t1", "t2", "t3"])
        self.check(
            "SELECT * FROM t1 a, LATERAL (SELECT * FROM t2 WHERE t2.id = a.id) b",
            ["t1", "t2"])

    def test_parenthesized_join_groups(self):
        sql = """
            SELECT *
            FROM (t1 a
                  JOIN (t2 b LEFT JOIN t3 c ON b.id = c.id) ON a.id = b.id) j,
                 t4
        """
        self.check(sql, ["t1", "t2", "t3", "t4"])
        self.check("SELECT * FROM ((t1 JOIN t2 ON t1.id = t2.id)) x",
                   ["t1", "t2"])

    def test_join_condition_subqueries(self):
        sql = """
            SELECT *
            FROM t1
            JOIN t2 ON t1.id = t2.id
                    AND t2.x IN (SELECT x FROM t3 WHERE t3.flag = 1)
            JOIN t4 ON (t4.id, t4.kind) IN (SELECT id, kind FROM t5)
            LEFT JOIN t6 ON t6.id = t1.id AND EXISTS
                 (SELECT 1 FROM t7 WHERE t7.id = t6.id)
        """
        self.check(sql, ["t1", "t2", "t3", "t4", "t5", "t6", "t7"])

    def test_using_join_and_using_parentheses(self):
        sql = """
            SELECT * FROM t1
            JOIN t2 USING (id, tenant_id)
            JOIN t3 ON t2.id = t3.id
        """
        self.check(sql, ["t1", "t2", "t3"])

    # ------------------------------------------------------------------
    # Functions, derived tables, subqueries
    # ------------------------------------------------------------------
    def test_table_functions_are_excluded(self):
        sql = """
            SELECT *
            FROM real_t r
            JOIN TABLE(my_pkg.split(r.csv, ',')) f ON 1 = 1
            JOIN JSON_TABLE(r.doc, '$.items[*]'
                            COLUMNS (id NUMBER PATH '$.id',
                                     name VARCHAR2(20) PATH '$.name')) jt ON 1 = 1
            LEFT JOIN XMLTABLE('/rows/row' PASSING r.xml
                               COLUMNS val VARCHAR2(10) PATH 'val') xt ON 1 = 1
            CROSS JOIN UNNEST(r.arr) u
            CROSS JOIN generate_series(1, 10) gs
            OUTER APPLY dbo.fn_latest(r.id) ap
            JOIN ROWS FROM (fn_a(1, 2), fn_b(3, 4)) AS rf(a, b) ON 1 = 1
        """
        self.check(sql, ["real_t"])

    def test_values_constructors_and_table_variables(self):
        self.check(
            "SELECT * FROM (VALUES (1, 'a'), (2, 'b')) AS v(id, name)",
            [])
        self.check(
            "SELECT * FROM #temp t JOIN @table_var v ON v.id = t.id",
            ["#temp"])

    def test_derived_tables_and_nested_derived_tables(self):
        sql = """
            SELECT *
            FROM (SELECT * FROM (SELECT * FROM inner_t) i) d
            JOIN (SELECT x FROM other_t WHERE x > 0) o ON d.id = o.x
        """
        self.check(sql, ["inner_t", "other_t"])
        self.check(
            "SELECT * FROM (WITH c AS (SELECT * FROM hidden) SELECT * FROM c) x",
            ["hidden"])

    def test_scalar_and_where_subqueries_keep_textual_order(self):
        sql = """
            SELECT (SELECT max(x) FROM first_sub) AS mx, a.*
            FROM outer_t a
            WHERE a.id IN (SELECT id FROM second_sub)
              AND EXISTS (SELECT 1 FROM third_sub t WHERE t.id = a.id)
              AND a.y = (SELECT y FROM fourth_sub)
        """
        self.check(sql, ["first_sub", "outer_t", "second_sub", "third_sub",
                         "fourth_sub"])

    def test_set_operations(self):
        sql = """
            SELECT * FROM t1
            UNION ALL
            SELECT * FROM t2
            MINUS
            SELECT * FROM t3
            INTERSECT
            SELECT * FROM t4
        """
        self.check(sql, ["t1", "t2", "t3", "t4"])

    def test_group_having_order_and_qualify_subqueries(self):
        sql = """
            SELECT dept, count(*) AS c
            FROM emp
            GROUP BY dept
            HAVING count(*) > (SELECT avg(c) FROM (SELECT count(*) c
                                                   FROM emp GROUP BY dept) z)
            QUALIFY row_number() OVER (PARTITION BY dept ORDER BY id) = 1
            ORDER BY (SELECT max(x) FROM t2)
        """
        self.check(sql, ["emp", "t2"])

    def test_lateral_and_apply(self):
        sql = """
            SELECT *
            FROM departments d
            CROSS APPLY (SELECT TOP 1 e.name FROM employees e
                         WHERE e.dept_id = d.id ORDER BY e.salary DESC) top_emp
            OUTER APPLY dbo.fn_bonus(d.id) b
        """
        self.check(sql, ["departments", "employees"])
        sql2 = """
            SELECT * FROM ONLY parent p
            CROSS JOIN LATERAL (SELECT * FROM child c WHERE c.pid = p.id) ch
        """
        self.check(sql2, ["parent", "child"])

    def test_from_in_expressions_is_not_a_clause(self):
        sql = """
            SELECT EXTRACT(YEAR FROM hire_date),
                   TRIM(BOTH ' ' FROM name),
                   SUBSTRING(code FROM 1 FOR 2)
            FROM employees
        """
        self.check(sql, ["employees"])

    # ------------------------------------------------------------------
    # CTEs / WITH
    # ------------------------------------------------------------------
    def test_basic_cte_and_aliases(self):
        sql = """
            WITH dept AS (
                SELECT department_id, count(*) cnt
                FROM hr.employees
                GROUP BY department_id
            )
            SELECT d.cnt, dep.department_name
            FROM dept d JOIN hr.departments dep ON dep.department_id = d.department_id
        """
        self.check(sql, ["hr.employees", "hr.departments"])

    def test_multiple_ctes_and_dependencies(self):
        sql = """
            WITH a AS (SELECT * FROM base_a),
                 b AS (SELECT * FROM a JOIN base_b ON a.id = base_b.id),
                 c AS (SELECT * FROM b)
            SELECT * FROM c
        """
        self.check(sql, ["base_a", "base_b"])

    def test_cte_column_list_materialized_and_recursive_keyword(self):
        self.check(
            """
            WITH RECURSIVE cte(n) AS (
                SELECT 1 FROM base1
                UNION ALL
                SELECT n + 1 FROM cte, base2 WHERE n < 5
            )
            SELECT * FROM cte
            """,
            ["base1", "base2"])
        self.check(
            """
            WITH cte AS MATERIALIZED (SELECT * FROM t1),
                 cte2 AS NOT MATERIALIZED (SELECT * FROM cte)
            SELECT * FROM cte2
            """,
            ["t1"])

    def test_recursive_cte_with_search_and_cycle(self):
        sql = """
            WITH RECURSIVE tree(id, parent_id) AS (
                SELECT id, parent_id FROM roots
                UNION ALL
                SELECT c.id, c.parent_id
                FROM categories c JOIN tree t ON c.parent_id = t.id
            )
            SEARCH DEPTH FIRST BY id SET ordercol
            CYCLE id SET is_cycle TO 'Y' DEFAULT 'N'
            SELECT * FROM tree
        """
        self.check(sql, ["roots", "categories"])

        sql2 = """
            WITH RECURSIVE t(n) AS (
                SELECT 1 FROM base1
                UNION ALL
                SELECT n + 1 FROM t, base2 WHERE n < 3
            )
            SEARCH BREADTH FIRST BY n SET ord,
            other_cte AS (SELECT * FROM base3)
            CYCLE n SET cyc TO 1 DEFAULT 0
            SELECT * FROM t JOIN other_cte ON 1 = 1
        """
        self.check(sql2, ["base1", "base2", "base3"])

    def test_cte_named_recursive(self):
        self.check(
            "WITH recursive AS (SELECT * FROM base) SELECT * FROM recursive",
            ["base"])
        self.check(
            "WITH recursive (a) AS (SELECT x FROM base) "
            "SELECT * FROM recursive",
            ["base"])

    def test_cte_scope_does_not_leak_out_of_derived_table(self):
        sql = """
            SELECT *
            FROM (WITH cte AS (SELECT * FROM hidden) SELECT * FROM cte) x
            JOIN cte ON 1 = 1
        """
        # The inner WITH only defines cte inside the derived table; the outer
        # "cte" is therefore a real table.
        self.check(sql, ["hidden", "cte"])

    def test_cte_reference_in_nested_subqueries(self):
        sql = """
            WITH cte AS (SELECT * FROM base)
            SELECT *
            FROM (SELECT * FROM cte WHERE id IN (SELECT id FROM cte)) x
            JOIN cte y ON x.id = y.id
        """
        self.check(sql, ["base"])

    def test_outer_cte_visible_inside_nested_with(self):
        sql = """
            WITH outer_cte AS (SELECT * FROM base)
            SELECT *
            FROM (WITH inner_cte AS (SELECT * FROM outer_cte)
                  SELECT * FROM inner_cte) x
        """
        self.check(sql, ["base"])

    def test_qualified_name_is_not_a_cte_reference(self):
        sql = """
            WITH cte AS (SELECT * FROM base)
            SELECT * FROM cte, myschema.cte
        """
        self.check(sql, ["base", "myschema.cte"])

    def test_cte_shadowing_and_self_reference(self):
        self.check("WITH cte AS (SELECT * FROM cte) SELECT * FROM cte", [])
        self.check(
            """
            WITH employees AS (SELECT * FROM other)
            SELECT * FROM employees
            """,
            ["other"])
        self.check(
            """
            WITH "MyCte" AS (SELECT * FROM base)
            SELECT * FROM "MyCte" JOIN "Other" o ON 1 = 1
            """,
            ["base", '"Other"'])

    def test_cte_used_by_union_branches(self):
        sql = """
            WITH c AS (SELECT * FROM t)
            SELECT * FROM c
            UNION ALL
            SELECT * FROM (SELECT * FROM c) x
            UNION ALL
            SELECT * FROM real_t
        """
        self.check(sql, ["t", "real_t"])

    def test_with_is_not_a_cte_in_start_with_or_table_hints(self):
        self.check(
            "SELECT * FROM employees START WITH manager_id IS NULL "
            "CONNECT BY PRIOR employee_id = manager_id",
            ["employees"])
        self.check(
            "SELECT * FROM t1 WITH (NOLOCK) JOIN t2 AS x WITH (NOLOCK) "
            "ON t1.id = x.id",
            ["t1", "t2"])
        self.check(
            "CREATE VIEW v AS SELECT * FROM t WITH CHECK OPTION",
            ["t"])
        self.check(
            "SELECT * FROM t FETCH FIRST 5 ROWS WITH TIES",
            ["t"])

    def test_cte_with_dml_returning(self):
        sql = """
            WITH moved AS (
                DELETE FROM source_table WHERE old = true RETURNING *
            )
            INSERT INTO archive_table SELECT * FROM moved
        """
        self.check(sql, ["source_table", "archive_table"])

    def test_scoped_cte_does_not_leak_to_next_statement(self):
        self.check(
            "WITH cte AS (SELECT * FROM base) SELECT * FROM cte; "
            "SELECT * FROM cte",
            ["base", "cte"])

    def test_oracle_with_function_declaration(self):
        sql = """
            WITH FUNCTION f(x NUMBER) RETURN NUMBER IS
            BEGIN
                RETURN x + 1;
            END;
            SELECT * FROM employees
        """
        self.check(sql, ["employees"])

    # ------------------------------------------------------------------
    # Oracle-specific syntax and lexing
    # ------------------------------------------------------------------
    def test_oracle_outer_join_operator_and_hierarchies(self):
        sql = """
            SELECT e.employee_id, d.department_name
            FROM employees e, departments d
            WHERE e.department_id = d.department_id(+)
              AND e.status = 'A'
        """
        self.check(sql, ["employees", "departments"])
        self.check(
            """
            SELECT * FROM employees
            START WITH manager_id IS NULL
            CONNECT BY PRIOR employee_id = manager_id
            ORDER SIBLINGS BY last_name
            FETCH FIRST 10 ROWS ONLY
            """,
            ["employees"])

    def test_oracle_flashback_partition_sample(self):
        self.check(
            "SELECT * FROM employees AS OF TIMESTAMP "
            "'2020-01-01 00:00:00' e JOIN departments d "
            "ON e.dept_id = d.id",
            ["employees", "departments"])
        self.check(
            "SELECT * FROM employees AS OF SCN 12345 e",
            ["employees"])
        self.check(
            "SELECT * FROM employees VERSIONS BETWEEN SCN 100 AND 200 e",
            ["employees"])
        self.check(
            "SELECT * FROM employees VERSIONS BETWEEN TIMESTAMP "
            "'2020-01-01 00:00:00' AND '2020-02-01 00:00:00' e",
            ["employees"])
        self.check(
            "SELECT * FROM employees PARTITION (p1) SAMPLE BLOCK (10) "
            "SEED (1) e",
            ["employees"])

    def test_oracle_pivot_unpivot_and_match_recognize(self):
        self.check(
            """
            SELECT * FROM sales
            PIVOT XML (SUM(amount) FOR quarter IN
                       (SELECT quarter FROM quarters))
            p
            """,
            ["sales", "quarters"])
        self.check(
            "SELECT * FROM sales UNPIVOT (amount FOR quarter IN "
            "(q1, q2, q3, q4)) u",
            ["sales"])
        self.check(
            """
            SELECT * FROM ticker MATCH_RECOGNIZE (
                PARTITION BY symbol ORDER BY tstamp
                MEASURES STRT.tstamp AS start_tstamp
                PATTERN (STRT DOWN+ UP+)
                DEFINE DOWN AS price < PREV(price),
                       UP AS price > PREV(price)
            ) mr
            """,
            ["ticker"])
        self.check(
            """
            SELECT * FROM sales
            MODEL DIMENSION BY (product, year)
                  MEASURES (amount)
                  RULES (amount['A', 2020] = amount['A', 2019] * 2)
            """,
            ["sales"])

    def test_large_oracle_report_query(self):
        sql = """
            WITH dept_totals AS (
                SELECT /*+ FULL(e) */ e.department_id, SUM(e.salary) total
                FROM hr.employees e
                WHERE e.hire_date >= DATE '2020-01-01'
                  AND e.status IN ('A', 'P')
                GROUP BY e.department_id
            ), ranked AS (
                SELECT d.department_name, dt.total,
                       RANK() OVER (ORDER BY dt.total DESC) rnk
                FROM dept_totals dt
                JOIN hr.departments d ON d.department_id = dt.department_id
            )
            SELECT r.department_name, r.total, l.city
            FROM ranked r
            JOIN hr.departments d ON d.department_name = r.department_name
            LEFT JOIN hr.locations l ON d.location_id = l.location_id
            WHERE r.rnk <= 5
              AND EXISTS (
                  SELECT 1
                  FROM hr.job_history jh
                  WHERE jh.department_id = d.department_id
                    AND jh.end_date IS NULL
              )
            ORDER BY r.total DESC
        """
        self.check(sql, ["hr.employees", "hr.departments", "hr.locations",
                         "hr.job_history"])

    def test_comments_hints_and_string_literals_hide_fake_tables(self):
        sql = """
            /* SELECT * FROM fake_table_1 */
            SELECT /*+ FULL(e) JOIN_FAKE(f) */ e.name
            FROM employees e -- JOIN fake_table_2
            WHERE e.note = 'FROM fake_table_3 JOIN fake_table_4'
              AND e.note2 = 'it''s FROM fake_table_5'
              AND e.note3 = N'national FROM fake_table_6'
        """
        self.check(sql, ["employees"])

    def test_oracle_q_quoted_literals(self):
        sql = """
            SELECT q'[FROM fake1 JOIN fake2]' AS a,
                   Q'!it's FROM fake3!' AS b,
                   nq'{FROM fake4}' AS c,
                   q'<x ] FROM fake5>' AS d
            FROM real_table
        """
        self.check(sql, ["real_table"])

    def test_oracle_backslash_in_plain_string_is_ordinary(self):
        sql = "SELECT 'C:\\' AS path FROM t WHERE x = 'a'"
        self.check(sql, ["t"])

    def test_postgres_dollar_quoted_and_escape_strings(self):
        sql = """
            SELECT $$ FROM fake1 JOIN fake2 $$,
                   $tag$ JOIN fake3 $tag$,
                   E'it\\'s FROM fake4'
            FROM real_table
        """
        self.check(sql, ["real_table"])

    def test_postgres_table_sampling(self):
        self.check(
            "SELECT * FROM t TABLESAMPLE SYSTEM (10) REPEATABLE (42) x",
            ["t"])
        self.check(
            "SELECT * FROM t TABLESAMPLE BERNOULLI (10) x",
            ["t"])

    def test_tsql_table_hints_top_option_and_system_time(self):
        self.check(
            """
            SELECT TOP 10 t.id, d.name
            FROM dbo.Tickets t WITH (NOLOCK)
            INNER JOIN dbo.Departments d WITH (NOLOCK) ON t.DeptId = d.Id
            WHERE t.Status = 'Open'
            OPTION (RECOMPILE)
            """,
            ["dbo.Tickets", "dbo.Departments"])
        for temporal in [
                "AS OF '2020-01-01'",
                "ALL",
                "FROM '2020-01-01' TO '2020-02-01'",
                "BETWEEN '2020-01-01' AND '2020-02-01'",
                "CONTAINED IN ('2020-01-01', '2020-02-01')"]:
            self.check(
                "SELECT * FROM dbo.Tickets FOR SYSTEM_TIME %s t "
                "JOIN dbo.Departments d ON t.DeptId = d.Id" % temporal,
                ["dbo.Tickets", "dbo.Departments"])

    def test_oracle_temporal_validity_period(self):
        self.check(
            "SELECT * FROM t AS OF PERIOD FOR valid_time '2020-01-01' x "
            "JOIN u ON x.id = u.id",
            ["t", "u"])

    def test_mysql_index_hints_and_straight_join(self):
        sql = """
            SELECT `u`.`id`, `p`.`title`
            FROM `users` AS `u`
            STRAIGHT_JOIN `posts` AS `p` FORCE INDEX (idx_user)
                 ON `p`.`user_id` = `u`.`id`
            LEFT JOIN `comments` c USE INDEX (idx_post)
                 ON c.post_id = p.id
            WHERE `u`.`active` = 1
            LIMIT 10
        """
        self.check(sql, ["`users`", "`posts`", "`comments`"])

    def test_hive_lateral_view(self):
        sql = """
            SELECT p.id, tag, pos
            FROM products p
            LATERAL VIEW OUTER posexplode(p.tags) t AS pos, tag
            JOIN categories c ON p.category_id = c.id
        """
        self.check(sql, ["products", "categories"])
        self.check(
            "SELECT * FROM p LATERAL VIEW explode(x) t AS a, b "
            "LATERAL VIEW explode(y) u AS c",
            ["p"])

    def test_snowflake_flatten_qualify_and_time_travel(self):
        self.check(
            """
            SELECT *
            FROM events e,
                 LATERAL FLATTEN(input => e.payload:items) f
            QUALIFY ROW_NUMBER() OVER (PARTITION BY e.id ORDER BY e.ts DESC) = 1
            """,
            ["events"])
        self.check(
            "SELECT * FROM my_table AT (TIMESTAMP => '2020-01-01') AS t",
            ["my_table"])
        self.check(
            "SELECT * FROM my_table BEFORE (STATEMENT => 'abc') AS t",
            ["my_table"])

    def test_bigquery_backtick_table_and_unnest(self):
        sql = """
            SELECT u.id, o.total
            FROM `my-project.dataset.users` u
            JOIN `my-project.dataset.orders` o ON u.id = o.user_id
            CROSS JOIN UNNEST(u.tags) AS tag
            WHERE tag = 'vip'
        """
        self.check(sql, ["`my-project.dataset.users`",
                         "`my-project.dataset.orders`"])
        self.check(
            "SELECT * EXCEPT (password, ssn) "
            "       REPLACE (UPPER(name) AS name) "
            "FROM `proj.ds.users` u JOIN `proj.ds.orders` o ON u.id = o.uid",
            ["`proj.ds.users`", "`proj.ds.orders`"])

    # ------------------------------------------------------------------
    # DML / DDL statements
    # ------------------------------------------------------------------
    def test_insert_values_select_and_cte(self):
        self.check("INSERT INTO target (a, b) VALUES (1, 2)", ["target"])
        self.check(
            "INSERT INTO target (a) SELECT a FROM source WHERE x = 1",
            ["target", "source"])
        self.check(
            "INSERT INTO target (a) (SELECT a FROM source)",
            ["target", "source"])
        self.check(
            """
            INSERT INTO target (a)
            WITH c AS (SELECT a FROM source1 JOIN source2 ON 1 = 1)
            SELECT a FROM c
            """,
            ["target", "source1", "source2"])
        self.check(
            "INSERT t (a) OUTPUT inserted.a INTO audit_t (a) VALUES (1)",
            ["t", "audit_t"])

    def test_mysql_replace_into_and_replace_function(self):
        self.check(
            "REPLACE INTO target (a) SELECT a FROM source",
            ["target", "source"])
        self.check(
            "REPLACE LOW_PRIORITY INTO target SELECT * FROM source",
            ["target", "source"])
        self.check("SELECT REPLACE(name, 'a', 'b') FROM t", ["t"])

    def test_oracle_multi_table_insert(self):
        self.check(
            """
            INSERT ALL
              INTO t1 (a) VALUES (x)
              INTO t2 (a) VALUES (y)
            SELECT x, y FROM src
            """,
            ["t1", "t2", "src"])
        self.check(
            """
            INSERT FIRST
              WHEN salary > 10000 THEN
                INTO high_paid (id, sal) VALUES (employee_id, salary)
              ELSE
                INTO low_paid (id, sal) VALUES (employee_id, salary)
            SELECT employee_id, salary FROM employees
            """,
            ["high_paid", "low_paid", "employees"])

    def test_hive_insert_overwrite_table_vs_directory(self):
        self.check(
            "INSERT OVERWRITE TABLE tgt PARTITION (dt='2020') "
            "SELECT * FROM src",
            ["tgt", "src"])
        self.check(
            "INSERT INTO TABLE tgt PARTITION (dt='2020') SELECT * FROM src",
            ["tgt", "src"])
        self.check(
            "INSERT OVERWRITE DIRECTORY '/tmp/out' SELECT * FROM src",
            ["src"])

    def test_update_simple_subquery_and_from(self):
        self.check(
            """
            UPDATE employees e
            SET e.salary = (SELECT max(salary) FROM salaries s
                            WHERE s.emp_id = e.id)
            WHERE e.id = 1
            """,
            ["employees", "salaries"])
        # PostgreSQL style UPDATE ... FROM.
        self.check(
            """
            UPDATE accounts a
            SET balance = a.balance + d.amount
            FROM deposits d
            WHERE a.id = d.account_id
            """,
            ["accounts", "deposits"])
        # SQL Server style UPDATE alias ... FROM table alias JOIN ...
        self.check(
            """
            UPDATE e
            SET e.salary = d.budget
            FROM employees e
            INNER JOIN departments d ON e.dept_id = d.id
            WHERE d.id = 1
            """,
            ["employees", "departments"])

    def test_update_mysql_joins_and_modifiers(self):
        self.check(
            """
            UPDATE t1
            JOIN t2 ON t1.id = t2.id
            LEFT JOIN t3 ON t2.id = t3.id
            SET t1.value = t2.value
            WHERE t3.flag = 1
            """,
            ["t1", "t2", "t3"])
        self.check(
            "UPDATE LOW_PRIORITY IGNORE t1, t2 SET t1.x = t2.x",
            ["t1", "t2"])
        self.check(
            """
            UPDATE TOP (5) e
            SET e.x = 1
            FROM employees e JOIN departments d ON e.dept_id = d.id
            """,
            ["employees", "departments"])

    def test_delete_forms(self):
        self.check(
            "DELETE FROM t WHERE id IN (SELECT id FROM u)",
            ["t", "u"])
        self.check(
            "DELETE FROM employees e WHERE e.id = 1",
            ["employees"])
        self.check(
            "DELETE FROM t USING u JOIN v ON u.id = v.id "
            "WHERE t.id = u.id AND t.x IN (SELECT x FROM w)",
            ["t", "u", "v", "w"])
        # SQL Server DELETE alias FROM table alias ...
        self.check(
            "DELETE e FROM employees e JOIN departments d "
            "ON e.dept_id = d.id WHERE d.name = 'Old'",
            ["employees", "departments"])
        # MySQL DELETE aliases FROM tables ...
        self.check(
            "DELETE t1 FROM t1 JOIN t2 ON t1.id = t2.id WHERE t2.x = 1",
            ["t1", "t2"])
        self.check("DELETE employees WHERE id = 1", ["employees"])
        self.check(
            """
            WITH doomed AS (SELECT id FROM source WHERE x = 1)
            DELETE FROM target WHERE id IN (SELECT id FROM doomed)
            """,
            ["source", "target"])

    def test_merge_forms(self):
        sql = """
            MERGE /*+ MERGE(t) */ INTO target t
            USING (SELECT s1.id, s1.val
                   FROM source1 s1 JOIN source2 s2 ON s1.id = s2.id) s
            ON (t.id = s.id)
            WHEN MATCHED THEN
                UPDATE SET t.val = s.val
            WHEN NOT MATCHED THEN
                INSERT (id, val) VALUES (s.id, s.val)
        """
        self.check(sql, ["target", "source1", "source2"])
        self.check(
            """
            MERGE INTO target t
            USING src s
            ON (t.id = s.id)
            WHEN MATCHED THEN UPDATE SET t.val = s.val
            WHEN NOT MATCHED THEN
                INSERT (id, val) VALUES (s.id,
                    (SELECT max(x) FROM extra_t))
            """,
            ["target", "src", "extra_t"])
        self.check(
            """
            WITH c AS (SELECT id, val FROM base)
            MERGE INTO target t USING c s ON (t.id = s.id)
            WHEN MATCHED THEN UPDATE SET t.val = s.val
            """,
            ["base", "target"])

    def test_truncate_statements(self):
        self.check("TRUNCATE TABLE hr.employees", ["hr.employees"])
        self.check("TRUNCATE hr.employees", ["hr.employees"])
        self.check('TRUNCATE TABLE "My Table"', ['"My Table"'])
        self.check(
            "TRUNCATE TABLE t DROP ALL STORAGE CASCADE",
            ["t"])
        # PostgreSQL multi-table TRUNCATE and options.
        self.check(
            "TRUNCATE TABLE t1, t2 RESTART IDENTITY CASCADE",
            ["t1", "t2"])
        self.check(
            "TRUNCATE TABLE ONLY public.bigtable RESTART IDENTITY",
            ["public.bigtable"])
        # Snowflake IF EXISTS, Hive/Oracle partition, SQL Server option.
        self.check(
            "TRUNCATE TABLE IF EXISTS db.sch.t",
            ["db.sch.t"])
        self.check(
            "TRUNCATE TABLE t PARTITION (p1)",
            ["t"])
        self.check(
            "TRUNCATE TABLE t WITH (PARTITIONS (1, 2))",
            ["t"])
        # TRUNCATE as a MySQL numeric function is not a statement.
        self.check("SELECT TRUNCATE(1.234, 2) FROM t", ["t"])
        # A trigger's ON table is not a TRUNCATE target.
        self.check(
            "CREATE TRIGGER trg BEFORE TRUNCATE ON target_t "
            "FOR EACH STATEMENT EXECUTE FUNCTION f()",
            [])

    def test_create_table_as_select_and_view(self):
        self.check(
            "CREATE TABLE new_t AS SELECT * FROM src_t WHERE x = 1",
            ["src_t"])
        self.check(
            "CREATE TABLE new_t AS (SELECT * FROM src_t)",
            ["src_t"])
        self.check(
            "CREATE VIEW v AS SELECT * FROM src_v",
            ["src_v"])
        self.check(
            "CREATE MATERIALIZED VIEW mv REFRESH COMPLETE AS "
            "SELECT * FROM src_mv JOIN dim_mv ON 1 = 1",
            ["src_mv", "dim_mv"])
        self.check(
            "SELECT * INTO dbo.BackupTickets FROM dbo.Tickets WHERE x = 1",
            ["dbo.Tickets"])

    def test_ddl_and_privileges_are_not_queries(self):
        self.check("CREATE TABLE t (id NUMBER, name VARCHAR2(20))", [])
        self.check("GRANT SELECT, INSERT, UPDATE, DELETE ON t TO u", [])

    def test_trigger_and_plsql_blocks_are_not_mistaken_for_dml(self):
        # Trigger DDL target tables should not be added; a SELECT inside the
        # body is still a query and is extracted.
        sql = """
            CREATE OR REPLACE TRIGGER trg
            AFTER INSERT OR UPDATE OR DELETE ON target_t
            FOR EACH ROW
            BEGIN
                INSERT INTO audit_t (id) VALUES (:NEW.id);
                UPDATE summary_t SET n = n + 1;
            END;
        """
        self.check(sql, ["audit_t", "summary_t"])

    # ------------------------------------------------------------------
    # (statement_type, table_name) tuple API
    # ------------------------------------------------------------------
    def test_tuple_api_for_select(self):
        self.check_refs(
            """
            SELECT e.employee_id, d.department_name
            FROM hr.employees e
            JOIN hr.departments d ON e.department_id = d.department_id
            WHERE e.id IN (SELECT id FROM hr.audit_log)
            """,
            [("SELECT", "hr.employees"),
             ("SELECT", "hr.departments"),
             ("SELECT", "hr.audit_log")])
        self.check_refs(
            "SELECT * FROM emp JOIN EMP ON emp.id = EMP.id",
            [("SELECT", "emp")])
        self.check_refs(
            "SELECT * FROM t WHERE id IN (SELECT id FROM t)",
            [("SELECT", "t")])

    def test_tuple_api_mixed_statement_script(self):
        sql = """
            SELECT * FROM a;
            INSERT INTO b (x) SELECT x FROM c;
            UPDATE d SET x = (SELECT max(x) FROM e)
             WHERE id IN (SELECT id FROM f);
            DELETE FROM g WHERE id IN (SELECT id FROM h);
            MERGE INTO i USING j ON (i.id = j.id)
              WHEN MATCHED THEN UPDATE SET i.x = j.x;
            TRUNCATE TABLE k;
        """
        self.check_refs(sql, [
            ("SELECT", "a"),
            ("INSERT", "b"),
            ("SELECT", "c"),
            ("UPDATE", "d"),
            ("SELECT", "e"),
            ("SELECT", "f"),
            ("DELETE", "g"),
            ("SELECT", "h"),
            ("MERGE", "i"),
            ("MERGE", "j"),
            ("TRUNCATE", "k"),
        ])
        self.assertEqual(
            extract_table_names(sql),
            ["a", "b", "c", "d", "e", "f", "g", "h", "i", "j", "k"])

    def test_tuple_api_dml_targets_and_nested_selects(self):
        self.check_refs(
            "INSERT INTO target (a) SELECT a FROM source",
            [("INSERT", "target"), ("SELECT", "source")])
        self.check_refs(
            "INSERT INTO t SELECT * FROM t",
            [("INSERT", "t"), ("SELECT", "t")])
        self.check_refs(
            "REPLACE INTO target (a) SELECT a FROM source",
            [("REPLACE", "target"), ("SELECT", "source")])
        self.check_refs(
            "UPDATE t SET x = (SELECT max(x) FROM s)",
            [("UPDATE", "t"), ("SELECT", "s")])
        self.check_refs(
            "DELETE FROM t WHERE id IN (SELECT id FROM s)",
            [("DELETE", "t"), ("SELECT", "s")])
        self.check_refs(
            """
            MERGE INTO tgt t
            USING (SELECT * FROM src) s ON (t.id = s.id)
            WHEN MATCHED THEN UPDATE SET t.x = s.x
            """,
            [("MERGE", "tgt"), ("SELECT", "src")])
        self.check_refs(
            """
            UPDATE e SET e.x = d.x
            FROM employees e JOIN departments d ON e.dept_id = d.id
            """,
            [("UPDATE", "employees"), ("UPDATE", "departments")])
        self.check_refs(
            "UPDATE t SET x = 1 FROM u",
            [("UPDATE", "t"), ("UPDATE", "u")])
        self.check_refs(
            "TRUNCATE TABLE t1, t2 RESTART IDENTITY CASCADE",
            [("TRUNCATE", "t1"), ("TRUNCATE", "t2")])
        self.check_refs(
            """
            WITH moved AS (
                DELETE FROM source_table WHERE old = true RETURNING *
            )
            INSERT INTO archive_table SELECT * FROM moved
            """,
            [("DELETE", "source_table"), ("INSERT", "archive_table")])

    def test_tuple_api_cte_and_deduplication(self):
        self.check_refs(
            """
            WITH c AS (SELECT * FROM base)
            INSERT INTO tgt SELECT * FROM c
            """,
            [("SELECT", "base"), ("INSERT", "tgt")])
        self.check_refs(
            "SELECT * FROM t; DELETE FROM T; SELECT * FROM T",
            [("SELECT", "t"), ("DELETE", "T")])
        self.check_refs(
            "SELECT * FROM t; INSERT INTO t SELECT * FROM t",
            [("SELECT", "t"), ("INSERT", "t")])
        self.check_refs(
            "SELECT * FROM TABLE(my_func(1))",
            [])

    # ------------------------------------------------------------------
    # Error handling and input types
    # ------------------------------------------------------------------
    def test_parse_errors(self):
        bad_queries = [
            "SELECT * FROM t WHERE x = 'unterminated",
            "SELECT q'[unterminated FROM t",
            "SELECT $$ unterminated FROM t",
            'SELECT * FROM "unterminated',
            "SELECT * FROM [unterminated",
            "SELECT * FROM t /* unterminated",
            "SELECT * FROM (t1 JOIN t2 ON t1.id = t2.id",
            "SELECT * FROM t1) JOIN t2 ON 1 = 1",
        ]
        for sql in bad_queries:
            self.assertRaises(SQLParseError, extract_tables, sql)

    def test_invalid_input_type(self):
        self.assertRaises(TypeError, extract_tables, None)
        self.assertRaises(TypeError, extract_tables, 123)


if __name__ == "__main__":
    unittest.main()
