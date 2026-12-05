"""Run the assigned Person 1/2 cases plus the duplicate-submission regression."""
import argparse
from pathlib import Path
import subprocess
import sys

p=argparse.ArgumentParser(description=__doc__)
p.add_argument('--fast',action='store_true',help='development only: time_scale=0.02')
p.add_argument('--jobs',type=int,default=1)
a=p.parse_args()
root=Path(__file__).resolve().parents[1]
subprocess.run([sys.executable,'-m','pytest','tests','-q','--junitxml=report/test-results.xml'],cwd=root,check=True)
subprocess.run([sys.executable,'-m','rig.run',*[f'recipes/FM-{i:02}.yaml' for i in (1,2,8,9,15)],
                '--mode','both','--time-scale','0.02' if a.fast else '1.0','--jobs',str(a.jobs)],cwd=root,check=True)
