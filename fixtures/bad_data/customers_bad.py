CUSTOMERS_BAD_NULLS = [
    {"customer_id": None,   "first_name": "Alice", "last_name": "Null",
     "email": "alice@email.com", "kyc_status": "VERIFIED"},
    {"customer_id": "C901", "first_name": "Bob",   "last_name": "Good",
     "email": "bob@email.com",   "kyc_status": "VERIFIED"},
    {"customer_id": None,   "first_name": "Carol", "last_name": "Null",
     "email": None,              "kyc_status": "PENDING"},
]

CUSTOMERS_BAD_DOMAIN = [
    {"customer_id": "C801", "first_name": "X", "last_name": "Y",
     "email": "x@y.com", "kyc_status": "UNKNOWN"},
    {"customer_id": "C802", "first_name": "A", "last_name": "B",
     "email": "a@b.com", "kyc_status": "MAYBE"},
    {"customer_id": "C803", "first_name": "P", "last_name": "Q",
     "email": "p@q.com", "kyc_status": "VERIFIED"},
]
