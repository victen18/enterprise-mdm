"""Create deterministic multi-source data containing realistic MDM defects."""
from pathlib import Path
import csv, json

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "data" / "input"

CRM = [
 {"customer_id":"C001","first_name":"Vikram","last_name":"Nimmakuri","dob":"1990-04-12","email":"VIKRAM@MAIL.COM","phone":"+91 98765 43210","address":"12 MG Road","country":"India","updated_at":"2026-07-01T10:00:00"},
 {"customer_id":"C002","first_name":"Anita","last_name":"Rao","dob":"1988-09-01","email":"anita@example.com","phone":"+91 90000 11111","address":"4 Park Street","country":"IN","updated_at":"2026-07-02T09:00:00"},
 {"customer_id":"C003","first_name":"John","last_name":"Smith","dob":"1985-02-10","email":"john.one@example.com","phone":"+1 212 555 0101","address":"80 Main Street","country":"US","updated_at":"2026-07-03T09:00:00"},
 {"customer_id":"C004","first_name":"Future","last_name":"Person","dob":"2099-01-01","email":"future@example.com","phone":"","address":"1 Time Road","country":"IN","updated_at":"2026-07-03T09:00:00"}
]
PORTAL = [
 {"member_id":"P100","given_name":" vikram ","family_name":"N.","birth_date":"12/04/1990","email_address":"vikram@mail.com","mobile":"9876543210","street":"12, M.G. Rd.","country_code":"IND","last_modified":"2026-07-10T10:00:00"},
 {"member_id":"P101","given_name":"Anitha","family_name":"Rao","birth_date":"1988-09-01","email_address":"anita@example.com","mobile":"9000011111","street":"4 Park St","country_code":"India","last_modified":"2026-07-11T10:00:00"},
 {"member_id":"P102","given_name":"John","family_name":"Smith","birth_date":"1985-02-10","email_address":"john.two@example.com","mobile":"+1 646 555 0199","street":"9 West Avenue","country_code":"USA","last_modified":"2026-07-12T10:00:00"},
 {"member_id":"P103","given_name":"","family_name":"Missing","birth_date":"","email_address":"not-an-email","mobile":"","street":"Unknown","country_code":"IN","last_modified":"2026-07-12T10:00:00"}
]
EMPLOYER = [
 {"employee_id":"E900","fname":"Vikram","lname":"Nimmakuri","date_of_birth":"1990-04-12","work_email":"vikram.new@mail.com","telephone":"0091-98765-43210","home_address":"12 MG RD","country_name":"IN","modified_ts":"2026-07-20T08:00:00"},
 {"employee_id":"E901","fname":"Sara","lname":"Khan","date_of_birth":"1992-05-20","work_email":"sara@corp.com","telephone":"+91 98888 22222","home_address":"22 Lake View","country_name":"India","modified_ts":"2026-07-20T08:00:00"},
 {"employee_id":"E902","fname":"John","lname":"Smith","date_of_birth":"1985-02-10","work_email":"john.other@corp.com","telephone":"+1 415 555 0144","home_address":"500 Bay Road","country_name":"US","modified_ts":"2026-07-20T08:00:00"}
]

def write_csv(path, rows):
    with path.open("w", newline="", encoding="utf-8") as f:
        w=csv.DictWriter(f, fieldnames=rows[0].keys()); w.writeheader(); w.writerows(rows)

def main():
    OUT.mkdir(parents=True, exist_ok=True)
    write_csv(OUT/"crm_customers.csv", CRM)
    write_csv(OUT/"employer_members.csv", EMPLOYER)
    with (OUT/"portal_customers.jsonl").open("w", encoding="utf-8") as f:
        for row in PORTAL: f.write(json.dumps(row)+"\n")
    # Identical bytes under a second name to demonstrate checksum-based file rejection.
    (OUT/"crm_customers_duplicate.csv").write_bytes((OUT/"crm_customers.csv").read_bytes())
    print(f"Generated {len(CRM)+len(PORTAL)+len(EMPLOYER)} records in {OUT}")

if __name__ == "__main__": main()
