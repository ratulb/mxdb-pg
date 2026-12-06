from std.collections import List
from std.sys import argv

from src.struct_cli import run_cli


def main() raises:
    var args = List[String]()
    for a in argv():
        args.append(String(a))
    print(run_cli(args), end="")
