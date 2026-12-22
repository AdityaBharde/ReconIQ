import csv
import sys
from pathlib import Path


def generate(folder, n=100000):
    folder = Path(folder)
    folder.mkdir(parents=True, exist_ok=True)
    for source in ('transactions', 'settlements', 'ledger'):
        with (folder / (source + '.csv')).open('w', newline='') as f:
            out = csv.writer(f)
            out.writerow(['id', 'account', 'day', 'category', 'currency', 'amount'])
            for i in range(1, n + 1):
                if (source, i) in [('ledger', 9), ('settlements', 10)]:
                    continue
                cents = i % 100000 + 100 + int(source == 'ledger' and i == 11)
                row = [str(i), f'A{i%100}', f'2026-01-{1+i%28:02}', 
                       'CARD' if i%2 else 'WIRE', 'INR', f'{cents//100}.{cents%100:02}']
                if source == 'transactions':
                    for key, col, value in [(1,1,''),(2,2,'bad'),(3,5,'abc'),(4,4,'XYZ'),
                                            (5,5,'0'),(6,1,'unknown'),(7,5,'1.123')]:
                        if i == key:
                            row[col] = value
                out.writerow(row)
                if (source, i) in [('transactions', 8), ('settlements', 12)]:
                    out.writerow(row)


if __name__ == '__main__':
    generate(*sys.argv[1:2], int(sys.argv[2]) if len(sys.argv)>2 else 100000)
