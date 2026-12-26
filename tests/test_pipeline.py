import csv
import io
import json
import sys
import tempfile
import unittest
from collections import defaultdict
from contextlib import redirect_stdout
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch

REPO_ROOT = Path(__file__).resolve().parents[1]
SCRIPTS_DIR = REPO_ROOT / "scripts"
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import generar_ventas_ferreteria  # noqa: E402

EXPECTED_HEADER = [
    "id_venta",
    "fecha",
    "producto",
    "categoria",
    "cantidad",
    "precio_unitario",
    "total_venta",
]


class TestSalesGenerator(unittest.TestCase):
    def test_generates_55000_valid_rows_and_reproduces_report_metrics(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            output_csv = Path(tmpdir) / "ventas_ferreteria.csv"
            with (
                patch.object(generar_ventas_ferreteria, "DESTINO", output_csv),
                redirect_stdout(io.StringIO()),
            ):
                generar_ventas_ferreteria.main()

            with output_csv.open(encoding="utf-8", newline="") as handle:
                reader = csv.reader(handle)
                header = next(reader)
                self.assertEqual(header, EXPECTED_HEADER)

                row_count = 0
                total_revenue = Decimal("0")
                revenue_by_product: dict[str, Decimal] = defaultdict(Decimal)
                revenue_by_month: dict[str, Decimal] = defaultdict(Decimal)

                for row in reader:
                    row_count += 1
                    cantidad = int(row[4])
                    precio = Decimal(row[5])
                    total = Decimal(row[6])

                    self.assertGreater(cantidad, 0)
                    self.assertGreater(precio, Decimal("0"))
                    self.assertEqual(total, precio * cantidad)

                    total_revenue += total
                    revenue_by_product[row[2]] += total
                    revenue_by_month[row[1][:7]] += total

            self.assertEqual(row_count, 55_000)
            self.assertEqual(total_revenue, Decimal("1598722.53"))

            ranking = sorted(revenue_by_product.items(), key=lambda item: item[1], reverse=True)
            self.assertEqual(ranking[0], ("Pintura latex blanca 1 gal", Decimal("194866.25")))
            self.assertEqual(ranking[-1], ("Codo PVC 1/2 pulgada", Decimal("8017.98")))

            peak_month = max(revenue_by_month.items(), key=lambda item: item[1])
            self.assertEqual(peak_month, ("2025-12", Decimal("166510.76")))

    def test_is_deterministic_and_matches_sample_csv(self) -> None:
        sample_csv = REPO_ROOT / "data" / "sample_ventas_ferreteria.csv"
        self.assertTrue(sample_csv.exists())

        with tempfile.TemporaryDirectory() as tmpdir:
            run_one = Path(tmpdir) / "run_1.csv"
            run_two = Path(tmpdir) / "run_2.csv"

            for destination in (run_one, run_two):
                with (
                    patch.object(generar_ventas_ferreteria, "DESTINO", destination),
                    redirect_stdout(io.StringIO()),
                ):
                    generar_ventas_ferreteria.main()

            first_content = run_one.read_text(encoding="utf-8")
            second_content = run_two.read_text(encoding="utf-8")
            self.assertEqual(first_content, second_content)

            sample_lines = sample_csv.read_text(encoding="utf-8").splitlines()
            generated_lines = first_content.splitlines()
            self.assertEqual(len(sample_lines), 101)
            self.assertEqual(sample_lines, generated_lines[:101])


class TestStepFunctionsDefinition(unittest.TestCase):
    def test_asl_definition_is_valid_and_targets_glue_job(self) -> None:
        asl_path = REPO_ROOT / "orchestration" / "orquestacion_ferreteria.asl.json"
        definition = json.loads(asl_path.read_text(encoding="utf-8"))

        states = definition["States"]
        start_state = definition["StartAt"]
        self.assertIn(start_state, states)

        glue_task = states["EjecutarGlue"]
        self.assertEqual(glue_task["Type"], "Task")
        self.assertEqual(glue_task["Resource"], "arn:aws:states:::glue:startJobRun.sync")
        self.assertEqual(glue_task["Parameters"]["JobName"], "FABRI-VENTAS-ETL-FERRETERIA")
        self.assertEqual(
            glue_task["Parameters"]["Arguments"]["--BUCKET"],
            "datalake-ferreteria-fabl-2026",
        )
        self.assertGreaterEqual(len(glue_task["Retry"]), 1)
        self.assertGreaterEqual(glue_task["Retry"][0]["MaxAttempts"], 1)

        next_state = glue_task["Next"]
        self.assertIn(next_state, states)
        self.assertEqual(states[next_state]["Type"], "Succeed")

        catch_next = glue_task["Catch"][0]["Next"]
        self.assertIn(catch_next, states)
        self.assertEqual(states[catch_next]["Type"], "Fail")


class TestAthenaQueries(unittest.TestCase):
    def test_sql_contains_five_queries_against_processed_table(self) -> None:
        sql_path = REPO_ROOT / "sql" / "athena_queries.sql"
        content = sql_path.read_text(encoding="utf-8")

        statements = [stmt.strip() for stmt in content.split(";") if "SELECT" in stmt.upper()]
        self.assertEqual(len(statements), 5)
        for statement in statements:
            self.assertIn("fabri_technology_db.ventas_procesadas", statement)

        # Q2 & Q3 expose ventas and unidades matching README tables; Q4 formats YYYY-MM.
        for idx in (1, 2):
            self.assertIn("COUNT(*) AS ventas", statements[idx])
            self.assertIn("SUM(cantidad) AS unidades", statements[idx])
        self.assertIn("date_format(fecha, '%Y-%m')", statements[3])


if __name__ == "__main__":
    unittest.main()
