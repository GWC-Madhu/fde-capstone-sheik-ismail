import csv
import json
import logging
from pathlib import Path

LOG_DIR = Path("Mini capstone\\Data Cleaning-01")
LOG_DIR.mkdir(parents=True, exist_ok=True)
logging.basicConfig(
    filename=LOG_DIR / "application.log",
    level=logging.ERROR,
    format="%(asctime)s - %(levelname)s - %(message)s",
)


class CustomerCleaner:
    def __init__(self, input_file, output_dir=None):
        self.input_file = Path(input_file)
        self.output_dir = Path(output_dir) if output_dir else self.input_file.parent
        self.valid_customers = []
        self.invalid_customers = []

    def validate_customer(self, row):
        # Clean extra spaces from string values
        customer = {k: (v.strip() if isinstance(v, str) else v) for k, v in row.items()}
        errors = []

        if not customer.get("id"):
            errors.append("Missing customer ID")
        if not customer.get("name"):
            errors.append("Missing customer name")
        if not customer.get("email"):
            errors.append("Missing email")

        try:
            age = int(customer.get("age", ""))
            if age <= 0:
                errors.append("Age must be greater than zero")
        except ValueError:
            errors.append("Invalid age")

        # Also validate ID is an integer if present
        customer_id = None
        if customer.get("id"):
            try:
                customer_id = int(customer["id"])
            except ValueError:
                errors.append("Invalid customer ID")

        if errors:
            self.invalid_customers.append({"customer": customer, "errors": errors})
            return

        customer["id"] = customer_id
        customer["age"] = age
        self.valid_customers.append(customer)

    def read_csv(self):
        try:
            with self.input_file.open("r", newline="", encoding="utf-8") as file:
                for row in csv.DictReader(file):
                    self.validate_customer(row)
        except FileNotFoundError:
            logging.error(f"File not found: {self.input_file}")
            raise

    def save_outputs(self):
        self.output_dir.mkdir(parents=True, exist_ok=True)

        json_path = self.output_dir / "clean_customers.json"
        with json_path.open("w", encoding="utf-8") as file:
            json.dump(self.valid_customers, file, indent=4)

        error_path = self.output_dir / "error_log.txt"
        with error_path.open("w", encoding="utf-8") as file:
            for item in self.invalid_customers:
                file.write(f"Customer: {item['customer']}\n")
                file.write(f"Errors: {', '.join(item['errors'])}\n\n")

        print(f"Saved {len(self.valid_customers)} valid customers.")
        print(f"Rejected {len(self.invalid_customers)} customers.")

    def run(self):
        self.read_csv()
        self.save_outputs()


if __name__ == "__main__":
    cleaner = CustomerCleaner("Mini capstone\\Data Cleaning-01\\customer.csv")
    cleaner.run()