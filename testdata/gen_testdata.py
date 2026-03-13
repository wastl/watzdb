import random
import csv

depts = ["Engineering", "Marketing", "Sales", "HR", "Finance", "Operations", "Legal", "Support"]
first_names = ["Alice","Bob","Carol","Dave","Eve","Frank","Grace","Hank","Iris","Jack",
               "Karen","Leo","Mia","Nate","Olivia","Paul","Quinn","Rose","Sam","Tina",
               "Uma","Victor","Wendy","Xander","Yara","Zoe","Aaron","Beth","Carl","Diana"]
last_names = ["Smith","Jones","Brown","Taylor","Wilson","Davis","Miller","Moore","Anderson",
              "Thomas","Jackson","White","Harris","Martin","Thompson","Garcia","Martinez",
              "Robinson","Clark","Rodriguez","Lewis","Lee","Walker","Hall","Allen","Young"]

random.seed(42)
with open("employees.csv", "w", newline="") as f:
    w = csv.writer(f)
    w.writerow(["name", "dept", "salary", "active"])
    for i in range(1000):
        name = random.choice(first_names) + " " + random.choice(last_names)
        dept = random.choice(depts)
        salary = random.randint(40000, 150000)
        active = random.choice(["true", "false"])
        w.writerow([name, dept, salary, active])

print("employees.csv written (1000 rows)")

products = ["Laptop","Mouse","Keyboard","Monitor","Headset","Webcam","Desk","Chair",
            "Tablet","Phone","Charger","Cable","Hub","Printer","Scanner","Speaker",
            "Microphone","Router","Switch","SSD","RAM","GPU","CPU","Case","PSU"]
customers = ["Acme Corp","Globex","Initech","Umbrella","Stark Industries","Wayne Enterprises",
             "Oscorp","LexCorp","Cyberdyne","Weyland-Yutani","Soylent Corp","Massive Dynamic",
             "Veridian Dynamics","Pied Piper","Hooli","Dunder Mifflin","Vandelay Industries"]

with open("orders.csv", "w", newline="") as f:
    w = csv.writer(f)
    w.writerow(["customer", "product", "quantity", "price", "shipped"])
    for i in range(1000):
        customer = random.choice(customers)
        product = random.choice(products)
        quantity = random.randint(1, 100)
        price = round(random.uniform(9.99, 999.99), 2)
        shipped = random.choice(["true", "false"])
        w.writerow([customer, product, quantity, price, shipped])

print("orders.csv written (1000 rows)")

locations = ["New York", "San Francisco", "Austin", "Seattle", "Boston",
             "Chicago", "Denver", "Atlanta", "Los Angeles", "Miami"]

with open("departments.csv", "w", newline="") as f:
    w = csv.writer(f)
    w.writerow(["name", "location", "budget", "headcount"])
    for dept in depts:
        # Each department gets ~125 rows with varying budget/headcount snapshots
        for _ in range(125):
            location = random.choice(locations)
            budget = random.randint(500000, 10000000)
            headcount = random.randint(5, 200)
            w.writerow([dept, location, budget, headcount])

print("departments.csv written (1000 rows)")
