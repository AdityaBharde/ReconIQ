import sys
import datetime
from reconiq.pipeline import recon

if __name__=='__main__':
    day=datetime.datetime.strptime(sys.argv[1],'%Y%m%d').strftime('%Y%m%d')
    with recon.connect() as db:
        print(recon.run(db,'daily'+day,'work/input/'+day,'airflow'))
