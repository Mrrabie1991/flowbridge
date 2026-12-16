"""Generate the deliberately messy demo data (deterministic: same output every time).

python examples/demo/make_data.py
"""

from __future__ import annotations

import csv
import random
from datetime import date, timedelta
from pathlib import Path

from openpyxl import Workbook

HERE = Path(__file__).parent / "data"
rng = random.Random(42)

CITIES = ["Tehran", "Mashhad", "Isfahan", "Shiraz", "Tabriz", "Karaj"]
PRODUCTS = [
    ("SKU-100", "Wireless Mouse", 12.5),
    ("SKU-200", "Mechanical Keyboard", 49.0),
    ("SKU-300", "USB-C Hub", 23.9),
    ("SKU-400", "27in Monitor", 189.0),
    ("SKU-500", "Laptop Stand", 31.0),
    ("SKU-600", "Webcam HD", 38.5),
]
FIRST = ["Sara", "Ali", "Maryam", "Reza", "Niloofar", "Hossein", "Zahra", "Amir", "Leila", "Omid"]
LAST = ["Ahmadi", "Karimi", "Hosseini", "Rahimi", "Moradi", "Jafari", "Ebrahimi", "Rostami"]


def customers() -> list[dict]:
    rows = []
    for i in range(1, 41):
        first, last = rng.choice(FIRST), rng.choice(LAST)
        rows.append(
            {
                "Customer ID": f"C{i:03d}",
                "Full Name": f"{first} {last}",
                "City": rng.choice(CITIES),
                "Segment": rng.choice(["Retail", "Retail", "Business", "VIP"]),
                "Email": f"{first.lower()}.{last.lower()}{i}@example.com",
            }
        )
    return rows


def orders(custs: list[dict]) -> list[dict]:
    start = date(2026, 12, 1)
    rows = []
    for n in range(1, 181):
        cust = rng.choice(custs)
        sku, _, price = rng.choice(PRODUCTS)
        day = start + timedelta(days=rng.randint(0, 13))
        qty = rng.choice([1, 1, 1, 2, 2, 3, 5])
        status = rng.choice(["paid", "Paid", "PAID ", "shipped", "Shipped", "pending", "cancelled"])
        date_text = day.isoformat() if rng.random() < 0.7 else day.strftime("%d/%m/%Y")
        rows.append(
            {
                "Order ID": f"ORD-{1000 + n}",
                "Order Date": date_text,
                "Customer ID": cust["Customer ID"] + (" " if rng.random() < 0.1 else ""),
                "SKU": sku,
                "Qty": str(qty),
                "Unit Price": f"{price:,.2f}",
                "Discount %": rng.choice(["", "", "", "5", "10", "15"]),
                "Status": status,
                "Contact Email": cust["Email"] if rng.random() > 0.05 else "",
                "Note": rng.choice(
                    ["", "", "", "", "", "  gift wrap  ", "deliver after 5pm", "TEST ORDER"]
                ),
            }
        )

    # The kinds of problems real exports have:
    rows[5]["Qty"] = "-2"  # negative quantity
    rows[12]["Unit Price"] = "N/A"  # not a number
    rows[20]["Order Date"] = "2026-13-45"  # impossible date
    rows[33]["Contact Email"] = "reza.at.example.com"  # broken email
    rows[41]["Customer ID"] = "C999"  # unknown customer
    rows[50]["Qty"] = "۳"  # Persian digit (valid: 3)
    rows[60]["Unit Price"] = "1,250.00"  # thousands separator (valid)
    rows.append(dict(rows[7], Status="shipped"))  # same order exported twice
    rows.append(dict(rows[15], Qty="4"))  # updated duplicate
    rows.append({k: "" for k in rows[0]})  # blank line in the export
    return rows


def main() -> None:
    HERE.mkdir(exist_ok=True)
    custs = customers()

    wb = Workbook()
    ws = wb.active
    ws.title = "customers"
    ws.append(list(custs[0]))
    for c in custs:
        ws.append(list(c.values()))
    wb.save(HERE / "customers.xlsx")

    rows = orders(custs)
    with (HERE / "orders_export.csv").open("w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)
    print(f"Wrote {len(custs)} customers and {len(rows)} order rows to {HERE}")


if __name__ == "__main__":
    main()
