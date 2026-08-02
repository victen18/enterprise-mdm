import csv, json, shutil, sys, tempfile, unittest
from pathlib import Path

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/"src"))
import generate_synthetic_data as synth
import mdm_pipeline as mdm

class TestFunctions(unittest.TestCase):
    def test_normalization(self):
        self.assertEqual(mdm.norm_email(" VIKRAM@MAIL.COM "),"vikram@mail.com")
        self.assertEqual(mdm.norm_phone("98765 43210"),"+919876543210")
        self.assertEqual(mdm.norm_address("12, M.G. Road"),"12 M G RD")
        self.assertEqual(mdm.norm_country("India"),"IN")

    def test_future_date_rule(self):
        rule={"type":"not_future_date","field":"date_of_birth"}
        self.assertFalse(mdm.eval_rule({"date_of_birth":"2099-01-01"},rule))

    def test_strong_identifier_match(self):
        a={"email_std":"a@b.com","phone_std":"","first_name_std":"A","last_name_std":"ONE","date_of_birth":"1990-01-01","address_std":"1 RD"}
        b={**a,"first_name_std":"Z"}
        self.assertGreaterEqual(mdm.pair_score(a,b,mdm.load_json("matching.json")["weights"])[-1],.85)

class TestEndToEnd(unittest.TestCase):
    @classmethod
    def setUpClass(cls): synth.main()
    def setUp(self): self.tmp=Path(tempfile.mkdtemp())
    def tearDown(self): shutil.rmtree(self.tmp)
    def test_pipeline_reconciles_and_consolidates(self):
        summary=mdm.run(ROOT/"data/input",self.tmp,"test-run")
        self.assertEqual(summary["status"],"SUCCESS")
        metrics=summary["metrics"]
        self.assertEqual(metrics["source_records"],11)
        self.assertEqual(metrics["canonical_records"],metrics["valid_records"]+metrics["quarantine_records"])
        self.assertGreater(metrics["duplicates_consolidated"],0)
        with (self.tmp/"reconciliation.csv").open() as f:
            self.assertTrue(all(r["status"]=="PASS" for r in csv.DictReader(f)))
        with (self.tmp/"match_decisions.csv").open() as f:
            self.assertIn("AUTO_MATCH",{r["decision"] for r in csv.DictReader(f)})
        with (self.tmp/"file_history.csv").open() as f:
            self.assertIn("DUPLICATE_SKIPPED",{r["status"] for r in csv.DictReader(f)})

if __name__=="__main__": unittest.main()
