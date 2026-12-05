"""Create the DataBridge demo databases.

source.db — a deliberately messy "legacy app" database:
  * emails in mixed case, some with stray spaces
  * ages and quantities stored as TEXT (one is the word "unknown")
  * dates in five different formats
  * money as text with thousands separators
  * booleans as yes/no/Y/true/0/n

target.db — the clean schema we want to migrate into (empty tables).

Run:  python demo/make_demo_db.py
"""

import os
import sqlite3

HERE = os.path.dirname(os.path.abspath(__file__))

USERS = [
    (1, "  Alice Chen ", "Alice.Chen@Example.COM", "29", "2024-01-05", "yes", "1,234.56"),
    (2, "Bob Li", "BOB.LI@example.com", "34", "05 Jan 2024", "no", "250.00"),
    (3, "Carol Wang", "carol.wang@Example.com", "41", "Jan 12, 2024", "Y", "3,000.75"),
    (4, "David Zhang", "david.zhang@example.com", "", "2024/02/01", "true", ""),
    (5, "Eva Liu", "EVA.LIU@EXAMPLE.COM", "unknown", "2024-02-14", "yes", "99.99"),
    (6, "Frank Zhou", " frank.zhou@example.com ", "52", "01.03.2024", "0", "10,000.00"),
    (7, "Grace Xu", "grace.xu@example.com", "23", "2024-03-15", "TRUE", "5.50"),
    (8, "Henry Wu", "henry.wu@example.com", "67", "Mar 20, 2024", "n", "720.25"),
    (9, "Ivy Zhao", "ivy.zhao@example.com", "31", "2024-04-02", "yes", "88.80"),
    (10, "Jack Ma", "jack.ma@example.com", "45", "02 Apr 2024", "no", "1,999.99"),
    (11, "Karen Sun", "karen.sun@example.com", "28", "2024-04-18", "y", "450.00"),
    (12, "Leo Huang", "leo.huang@example.com", "39", "Apr 25, 2024", "yes", "2,345.67"),
]

ORDERS = [
    (101, 1, "Keyboard", "2", "49.99", "2024-01-06 10:30:00", "SHIPPED"),
    (102, 1, "Mouse", "1", "25.50", "06/01/2024 11:15", "shipped"),
    (103, 2, "Monitor", "1", "199.00", "2024-01-07T09:00:00", "Pending "),
    (104, 3, "Laptop Stand", "3", "35.00", "Jan 13 2024 14:45", "cancelled"),
    (105, 3, "USB Cable", "two", "9.99", "2024-01-14 08:20:00", "shipped"),
    (106, 4, "Desk Lamp", "1", "29.95", "2024-02-02 19:05:00", "DELIVERED"),
    (107, 6, "Chair", "4", "89.00", "2024-03-02 12:00:00", "pending"),
    (108, 7, "Notebook", "10", "4.50", "2024-03-16 09:30:00", "shipped"),
    (109, 8, "Pen Set", "5", "12.00", "2024-03-21 16:40:00", "Delivered"),
    (110, 9, "Backpack", "1", "59.99", "2024-04-03 10:10:00", "SHIPPED"),
    (111, 10, "Water Bottle", "2", "15.00", "2024-04-19 13:25:00", "pending"),
    (112, 11, "Headphones", "1", "79.99", "2024-04-26 18:55:00", "shipped"),
    (113, 12, "Webcam", "1", "45.00", "2024-04-27 09:05:00", "delivered"),
    (114, 2, "Mouse Pad", "2", "8.99", "2024-01-08 15:35:00", "shipped"),
    (115, 6, "Desk", "1", "299.00", "2024-03-05 11:45:00", "Pending"),
    (116, 9, "Sticky Notes", "20", "1.25", "2024-04-04 14:00:00", "delivered"),
]


def make_source(path: str) -> None:
    conn = sqlite3.connect(path)
    conn.executescript(
        """
        DROP TABLE IF EXISTS users;
        DROP TABLE IF EXISTS orders;
        CREATE TABLE users (
            id INTEGER PRIMARY KEY,
            full_name TEXT,
            e_mail TEXT,
            user_age TEXT,
            signup_date TEXT,
            is_active TEXT,
            balance TEXT
        );
        CREATE TABLE orders (
            order_id INTEGER PRIMARY KEY,
            user_id INTEGER,
            product TEXT,
            qty TEXT,
            unit_price TEXT,
            ordered_at TEXT,
            status TEXT
        );
        """
    )
    conn.executemany("INSERT INTO users VALUES (?, ?, ?, ?, ?, ?, ?)", USERS)
    conn.executemany("INSERT INTO orders VALUES (?, ?, ?, ?, ?, ?, ?)", ORDERS)
    conn.commit()
    conn.close()


def make_target(path: str) -> None:
    conn = sqlite3.connect(path)
    conn.executescript(
        """
        DROP TABLE IF EXISTS users;
        DROP TABLE IF EXISTS orders;
        CREATE TABLE users (
            id INTEGER PRIMARY KEY,
            full_name TEXT,
            email TEXT,
            age INTEGER,
            signup_date DATE,
            is_active BOOLEAN,
            balance REAL
        );
        CREATE TABLE orders (
            order_id INTEGER PRIMARY KEY,
            user_id INTEGER,
            product TEXT,
            qty INTEGER,
            price REAL,
            ordered_at DATETIME,
            status TEXT
        );
        """
    )
    conn.commit()
    conn.close()


if __name__ == "__main__":
    src = os.path.join(HERE, "source.db")
    tgt = os.path.join(HERE, "target.db")
    make_source(src)
    make_target(tgt)
    print(f"Created {src} ({len(USERS)} users, {len(ORDERS)} orders)")
    print(f"Created {tgt} (clean schema, empty tables)")
