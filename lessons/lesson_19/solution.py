"""Use the promotion entry point for production releases."""
import argparse
from ztm.lib.cloud import Workspace

def guard(target, root, force=False):
    raise NotImplementedError

def deploy(client, target, force=False, root=None):
    raise NotImplementedError

def promote():
    raise NotImplementedError
if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('target', choices=['dev', 'prod'])
    parser.add_argument('--force', action='store_true')
    args = parser.parse_args()
    deploy(Workspace(), args.target, args.force)
