import sys
from pathlib import Path
from reconiq.pipeline.recon import connect


def check(batch,folder):
    with connect() as db:
        count,errors=db.execute("""with actual as (
             select id,result from reconciliation where batch=?)
             select count(*),count(*) filter(where expected is distinct from result)
             from read_csv(?,all_varchar=true) full outer join actual using(id)""",
             [batch,str(Path(folder)/'labels.csv')]).fetchone()
        if not count or errors:
            raise ValueError(f'{errors} mismatches across {count} records')
        print(f'All {count} expected labels match')


if __name__=='__main__':
    check(*sys.argv[1:])
