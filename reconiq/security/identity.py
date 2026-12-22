"""Local role verification for the CLI. Secrets stay out of arguments and Git."""
import getpass
import hashlib
import hmac
import json
import os
from pathlib import Path

FILE=Path('work/identities.json')


def derive(password,salt):
    return hashlib.scrypt(password.encode(),salt=bytes.fromhex(salt),n=16384,r=8,p=1).hex()


def provision(users):
    data={}
    for user,role,password in users:
        name=user.strip().casefold()
        if not name or name in data or role not in ('maker','checker') or len(password)<12:
            raise ValueError('Distinct identities and 12+ character secrets required')
        salt=os.urandom(16).hex()
        data[name]=dict(role=role,salt=salt,digest=derive(password,salt))
    FILE.parent.mkdir(exist_ok=True)
    with FILE.open('x') as f:
        json.dump(data,f)


def authenticate(user,role,secret):
    record=json.loads(FILE.read_text()).get(user.strip().casefold())
    if not record or record['role']!=role or not hmac.compare_digest(
            derive(secret,record['salt']),record['digest']):
        raise PermissionError('Invalid role or credential')


def check_cli(args):
    roles={'run':'maker','revise':'maker','review':'checker','approve':'checker'}
    if args[0] in roles:
        if len(args)!={'run':4,'revise':3,'review':4,'approve':4}[args[0]]:
            raise ValueError('Unexpected arguments')
        authenticate(args[-1],roles[args[0]],os.getenv('RECON_SECRET') or getpass.getpass())


if __name__=='__main__':
    provision([(input('Maker name: '),'maker',getpass.getpass('Maker password: ')),
               (input('Checker name: '),'checker',getpass.getpass('Checker password: '))])
