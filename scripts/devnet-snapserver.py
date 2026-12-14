"""Snapshot server for devnet-live.sh's restore scenarios (L..Q).

Usage: devnet-snapserver.py PORT DIR SLOW_FILE

Serves DIR on 127.0.0.1:PORT, as snapshots.gno.land serves its snapshots
(index.json, snapshots/<file>.tar.zst and <file>.tar.zst.sha256). While
SLOW_FILE exists, a .tar.zst is sent 64 KiB every 0.2 s, so that a restore
stays in its download step long enough to kill the supervisor there.
"""

import functools
import http.server
import os
import shutil
import sys
import time


class Handler(http.server.SimpleHTTPRequestHandler):
    slow_file = ""

    def copyfile(self, source, outputfile):
        if not (self.path.endswith(".tar.zst") and os.path.exists(self.slow_file)):
            shutil.copyfileobj(source, outputfile)
            return
        while True:
            chunk = source.read(64 << 10)
            if not chunk:
                return
            outputfile.write(chunk)
            outputfile.flush()
            time.sleep(0.2)

    def log_message(self, fmt, *args):
        print(fmt % args, flush=True)


def main():
    port, directory, slow = int(sys.argv[1]), sys.argv[2], sys.argv[3]
    Handler.slow_file = slow
    handler = functools.partial(Handler, directory=directory)
    with http.server.ThreadingHTTPServer(("127.0.0.1", port), handler) as srv:
        srv.serve_forever()


main()
