# -*- coding: utf-8 -*-
"""Example entry point for running sql_table_parser inside SPSS Modeler.

In SPSS Modeler's Jython script box, run this file with an absolute path,
for example:

    execfile(r"C:/path/to/project1/spss_modeler_example.py")

Keep sql_table_parser.py in the same folder as this file.  The code below adds
that folder to sys.path before importing sql_table_parser, because execfile()
does not add the script's directory to sys.path automatically (and does not
define __file__).
"""

import os
import sys

# Locate the folder containing this script.  Under execfile(), __file__ is not
# defined, so fall back to the executing frame's filename.  If your Modeler
# version does not support either, edit the last fallback path below.
try:
    _THIS_FILE = os.path.abspath(__file__)
except NameError:
    try:
        _THIS_FILE = os.path.abspath(sys._getframe().f_code.co_filename)
    except Exception:
        _THIS_FILE = r"C:\path\to\project1\spss_modeler_example.py"

_SCRIPT_DIR = os.path.dirname(_THIS_FILE)
if _SCRIPT_DIR not in sys.path:
    sys.path.insert(0, _SCRIPT_DIR)

from sql_table_parser import SQLParseError, extract_table_names, extract_tables


# ---------------------------------------------------------------------------
# Example usage -- replace this with your own SQL and Modeler logic.
# ---------------------------------------------------------------------------
sql = """
WITH recent_orders AS (
    SELECT customer_id, SUM(amount) total
    FROM sales.orders
    WHERE order_date >= DATE '2026-01-01'
    GROUP BY customer_id
)
SELECT c.customer_name, r.total
FROM recent_orders r
JOIN sales.customers c ON c.customer_id = r.customer_id
WHERE r.total > 1000
"""

for statement_type, table_name in extract_tables(sql):
    print("%s -> %s" % (statement_type, table_name))

# Output:
# SELECT -> sales.orders
# SELECT -> sales.customers
#
# If you need only table names:
# print(extract_table_names(sql))
