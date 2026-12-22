"""Deterministic synthetic distributions, not calibrated to customer data."""
import csv
import random
import sys
from datetime import date,timedelta
from pathlib import Path
from contextlib import ExitStack
from decimal import Decimal


def simulate(folder,n=100000,seed=42):
    business_day=date.fromisoformat(str(seed)) if len(str(seed))==8 else None
    rng=random.Random(seed)
    folder=Path(folder)
    folder.mkdir(parents=True,exist_ok=True)
    with ExitStack() as stack:
        files={}
        for name in ('transactions','settlements','ledger','labels'):
            f=stack.enter_context((folder/(name+'.csv')).open('w',newline=''))
            files[name]=csv.writer(f)
            files[name].writerow(['id','expected'] if name=='labels' else
                                 ['id','account','day','category','currency','amount'])
        for i in range(n):
            key=f'P{i:09}'
            category=rng.choices(['UPI','CARD','NEFT','IMPS'],[55,25,10,10])[0]
            cents=min(900000000,max(1,round(rng.lognormvariate(11,1.4))))
            amount=Decimal(cents).scaleb(-2)
            row=[key,f'A{rng.randrange(100)}',business_day or date(2025,1,1)+timedelta(days=rng.randrange(365)),
                 category,rng.choices(['INR','USD'],[98,2])[0],amount]
            issue=rng.choices(['OK','MISSING_LEDGER','MISMATCH','INVALID'],[97,1,1,1])[0]
            files['labels'].writerow([key,issue])
            files['transactions'].writerow(row)
            files['settlements'].writerow(row)
            if issue=='MISSING_LEDGER':
                continue
            if issue=='MISMATCH':
                row[-1]+=Decimal('0.01')
            if issue=='INVALID':
                row[1]='unknown'
            files['ledger'].writerow(row)


if __name__=='__main__':
    simulate(sys.argv[1],int(sys.argv[2]),int(sys.argv[3]) if len(sys.argv)>3 else 42)
