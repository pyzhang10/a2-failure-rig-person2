"""Create this project's virtual environment using an unmodified teacher kit.

python scripts/setup_env.py --kit "/absolute/path/Project A2"
"""
import argparse
import os
from pathlib import Path
import subprocess
import sys
import venv


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--kit',required=True,type=Path)
    args=p.parse_args()
    if sys.version_info < (3,12):
        p.error('Python 3.12 or newer is required')
    kit=args.kit.expanduser().resolve()
    if not (kit/'HANDOFF.md').is_file():
        p.error('--kit must name the teacher kit folder containing HANDOFF.md')
    root=Path(__file__).resolve().parents[1]
    folder=root/'.venv'
    if not folder.exists():venv.EnvBuilder(with_pip=True).create(folder)
    py=folder/('Scripts/python.exe' if os.name=='nt' else 'bin/python')
    subprocess.run([str(py),'-m','pip','install','-r','requirements-dev.txt'],cwd=kit,check=True)
    subprocess.run([str(py),'-m','pip','install','-r','requirements-dev.txt'],cwd=root,check=True)
    print('Setup complete. Set A2_KIT in the same terminal before running tests:')
    print(f'$env:A2_KIT = "{kit}"' if os.name=='nt' else f'export A2_KIT="{kit}"')
    print(f'Python executable: {py}')

if __name__=='__main__':main()
