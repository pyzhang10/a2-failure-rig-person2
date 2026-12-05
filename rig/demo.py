"""Start the supplied gateway, callee and local caller UI as one integration demo."""
import argparse
import asyncio
from pathlib import Path
import uvicorn
from caller.app import build_app
from rig.run import Chain


async def run(args):
    folder = Path(args.folder).resolve()
    folder.mkdir(parents=True, exist_ok=True)
    faults = {'fixed_ms':75000}
    if args.hang: faults={'hang':True}
    if args.require_input: faults['require_input']=True
    if args.require_auth: faults['require_auth']=True
    recipe = {'fm':'DEMO','profile':'apigee-default','transport':'poll',
              'callee_faults':{'contract':faults}}
    chain = Chain(recipe,'contract',args.time_scale,folder)
    await chain.start()
    print(f'Open http://127.0.0.1:{args.port}/ in your VDI browser. Ctrl+C stops the local demo.')
    app = build_app(chain.gateway_url,folder,args.time_scale)
    server = uvicorn.Server(uvicorn.Config(app,host='127.0.0.1',port=args.port,log_level='warning'))
    try:
        await server.serve()
    finally:
        await chain.stop()


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--port',type=int,default=9200)
    p.add_argument('--time-scale',type=float,default=1.0)
    p.add_argument('--folder',default='runtime/demo')
    p.add_argument('--hang',action='store_true')
    p.add_argument('--require-input',action='store_true')
    p.add_argument('--require-auth',action='store_true')
    asyncio.run(run(p.parse_args()))

if __name__=='__main__':main()
