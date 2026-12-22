"""Generate only the deterministic integration fixture. Never approve here."""
import recon
from generate import generate

if __name__=='__main__':
    folder='work/input/spark100000'
    generate(folder,100000)
    with recon.connect() as db:
        print(recon.run(db,'spark100000',folder,'demo-maker'))
        assert recon.status(db,'spark100000')['results']['OK']==99988
