import http.client
import http.server
import os
import subprocess
import sys
import tempfile
import threading
import urllib.parse


class _RaceHarness:
    def __init__(self, engine, url, server_db):
        self.engine = os.path.abspath(os.environ.get("DOLTLITE_SYSTEM", engine))
        self.upstream = urllib.parse.urlsplit(url)
        self.server_db = server_db
        self.state = {
            "sql": None,
            "reads": 0,
            "errors": [],
            "once": False,
            "put_sql": None,
            "puts": 0,
        }
        self.failures = []
        self.proxy = http.server.ThreadingHTTPServer(
            ("127.0.0.1", 0), self._make_proxy_handler()
        )
        self.thread = threading.Thread(
            target=self.proxy.serve_forever, daemon=True
        )
        self.thread.start()
        self.proxy_url = "http://127.0.0.1:%d%s" % (
            self.proxy.server_port,
            self.upstream.path,
        )

    def close(self):
        self.proxy.shutdown()
        self.proxy.server_close()
        self.thread.join()

    def sql(self, db, statement, allow_error=False):
        result = subprocess.run(
            [self.engine, "-bail", db, statement],
            text=True,
            capture_output=True,
            timeout=60,
        )
        if result.returncode and not allow_error:
            raise RuntimeError(result.stdout + result.stderr)
        return result.returncode, (result.stdout + result.stderr).strip()

    def check(self, name, condition):
        print("  %s: %s" % ("PASS" if condition else "FAIL", name), flush=True)
        if not condition:
            self.failures.append(name)

    def push(self, db, statement, peer_sql, once=False):
        self.state.update(sql=peer_sql, reads=0, once=once)
        try:
            result = self.sql(db, statement, allow_error=True)
            reads = self.state["reads"]
            self.check(
                "peer writes complete before ref install",
                not self.state["errors"] and reads > 0,
            )
            return result, reads
        finally:
            self.state["sql"] = None

    def _make_proxy_handler(self):
        harness = self

        class Proxy(http.server.BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def forward(self):
                conn = http.client.HTTPConnection(
                    harness.upstream.hostname,
                    harness.upstream.port,
                    timeout=60,
                )
                try:
                    body = self.rfile.read(
                        int(self.headers.get("Content-Length", 0))
                    )
                    if self.command == "PUT" and self.path.endswith("/refs-if"):
                        harness.state["puts"] += 1
                        if harness.state["put_sql"]:
                            peer_sql = harness.state["put_sql"]
                            harness.state["put_sql"] = None
                            harness.sql(
                                harness.server_db,
                                "PRAGMA busy_timeout=5000; " + peer_sql,
                            )
                    conn.request(
                    self.command, self.path, body,
                    {"X-Doltlite-Format-Version":
                     self.headers.get("X-Doltlite-Format-Version", "")})
                    response = conn.getresponse()
                    data = response.read()
                    if (
                        self.command == "GET"
                        and self.path.endswith("/refs")
                        and harness.state["sql"]
                    ):
                        harness.state["reads"] += 1
                        peer_sql = harness.state["sql"].replace(
                            "@READ@", str(harness.state["reads"])
                        )
                        harness.sql(
                            harness.server_db,
                            "PRAGMA busy_timeout=5000; " + peer_sql,
                        )
                        if harness.state["once"]:
                            harness.state["sql"] = None
                    self.send_response(response.status)
                    self.send_header("Content-Length", str(len(data)))
                    self.send_header(
                        "X-Doltlite-Format-Version",
                        response.getheader("X-Doltlite-Format-Version", ""))
                    self.end_headers()
                    self.wfile.write(data)
                except Exception as error:
                    harness.state["errors"].append(str(error))
                    print("proxy failure: %s" % error, file=sys.stderr, flush=True)
                    self.send_error(500)
                finally:
                    conn.close()

            do_GET = forward
            do_PUT = forward
            do_POST = forward

        return Proxy


def _run_busy_main_feature_pushes(harness, client):
    server_db = harness.server_db
    harness.sql(
        server_db,
        "CREATE TABLE t(id INTEGER PRIMARY KEY AUTOINCREMENT,v TEXT); "
        "INSERT INTO t(v) VALUES('base'); SELECT dolt_commit('-Am','base');",
    )
    harness.sql(
        client,
        "SELECT dolt_clone('%s'); SELECT dolt_checkout('-b','feature'); "
        "INSERT INTO t(v) VALUES('feature'); SELECT dolt_commit('-am','feature');"
        % harness.proxy_url,
    )
    for step in range(3):
        if step:
            harness.sql(
                client,
                "INSERT INTO t(v) VALUES('client'); SELECT dolt_commit('-am','next');",
            )
        peer = "UPDATE t SET v='peer' WHERE id=1; "
        peer += "INSERT INTO t(v) VALUES('writer'),('writer');"
        result, reads = harness.push(
            client, "SELECT dolt_push('origin','feature');", peer
        )
        harness.check(
            "busy-main feature push succeeds on first snapshot",
            result == (0, "0") and reads == 1,
        )
        if result != (0, "0"):
            print(result, flush=True)
            return False
        harness.check(
            "peer main rows survive feature push",
            harness.sql(server_db, "SELECT count(*) FROM t WHERE v='writer';")[1]
            == str(2 * (step + 1)),
        )
        harness.check(
            "peer sequence survives feature push",
            harness.sql(
                server_db, "SELECT seq FROM sqlite_sequence WHERE name='t';"
            )[1]
            == harness.sql(server_db, "SELECT max(id) FROM t;")[1],
        )
        local_tip = harness.sql(client, "SELECT dolt_hashof('feature');")[1]
        harness.check(
            "feature tip is installed",
            harness.sql(server_db, "SELECT dolt_hashof('feature');")[1]
            == local_tip,
        )

    result, reads = harness.push(
        client,
        "SELECT dolt_push('origin','feature');",
        "UPDATE t SET v='noop peer' WHERE id=1;",
    )
    harness.check(
        "busy-main no-op push succeeds on first snapshot",
        result == (0, "0") and reads == 1,
    )
    harness.check(
        "no-op push preserves peer working rows",
        harness.sql(server_db, "SELECT v FROM t WHERE id=1;")[1] == "noop peer",
    )

    harness.sql(server_db, "SELECT dolt_commit('-am','writer committed');")
    result, reads = harness.push(
        client,
        "SELECT dolt_push('origin','feature');",
        "UPDATE t SET v='new main' WHERE id=1; SELECT dolt_commit('-am','new main'); "
        "SELECT dolt_branch('peer_branch'); SELECT dolt_tag('peer_tag'); "
        "SELECT dolt_remote('add','peer_remote','file:///peer.db'); "
        "SELECT dolt_default_branch('peer_branch');",
    )
    harness.check(
        "peer commit does not invalidate another branch push",
        result == (0, "0") and reads == 1,
    )
    harness.check(
        "peer branch survives",
        harness.sql(
            server_db,
            "SELECT count(*) FROM dolt_branches WHERE name='peer_branch';",
        )[1]
        == "1",
    )
    harness.check(
        "peer tag survives",
        harness.sql(
            server_db,
            "SELECT count(*) FROM dolt_tags WHERE tag_name='peer_tag';",
        )[1]
        == "1",
    )
    harness.check(
        "peer remote survives",
        harness.sql(
            server_db,
            "SELECT count(*) FROM dolt_remotes WHERE name='peer_remote';",
        )[1]
        == "1",
    )
    harness.check(
        "peer commit survives",
        harness.sql(server_db, "SELECT message FROM dolt_log LIMIT 1;")[1]
        == "new main",
    )
    harness.check(
        "peer default-branch choice survives",
        harness.sql(server_db, "SELECT dolt_default_branch();")[1]
        == "peer_branch",
    )
    return True


def _run_tag_push_and_gc_races(harness, client):
    server_db = harness.server_db
    harness.sql(client, "SELECT dolt_tag('client_tag');")
    result, reads = harness.push(
        client,
        "SELECT dolt_push('origin','client_tag');",
        "UPDATE t SET v='tag peer @READ@' WHERE id=1;",
    )
    harness.check(
        "tag push preserves unrelated peer write",
        result == (0, "0") and reads == 2,
    )
    if result != (0, "0"):
        print(result, flush=True)
    harness.check(
        "pushed tag is present",
        harness.sql(
            server_db,
            "SELECT count(*) FROM dolt_tags WHERE tag_name='client_tag';",
        )[1]
        == "1",
    )
    harness.check(
        "tag push preserves the latest peer write",
        harness.sql(server_db, "SELECT v FROM t WHERE id=1;")[1] == "tag peer 2",
    )

    for change_refs in (False, True):
        tag = "gc_tag_refs" if change_refs else "gc_tag"
        harness.sql(
            client,
            "INSERT INTO t(v) VALUES('%s'); "
            "SELECT dolt_commit('-am','%s'); SELECT dolt_tag('%s');"
            % (tag, tag, tag),
        )
        peer = "SELECT dolt_branch('gc_peer'); " if change_refs else ""
        harness.state.update(put_sql=peer + "SELECT dolt_gc();", puts=0)
        result = harness.sql(
            client, "SELECT dolt_push('origin','%s');" % tag, allow_error=True
        )
        harness.check(
            "tag push retries server GC",
            result == (0, "0") and harness.state["puts"] >= 2,
        )
        if result != (0, "0"):
            print(result, flush=True)
        graph = harness.sql(
            server_db,
            "SELECT dolt_checkout('-b','verify_%s','%s'); "
            "SELECT count(*) FROM t WHERE v='%s';" % (tag, tag, tag),
            allow_error=True,
        )
        harness.check(
            "tag commit graph survives GC retry",
            graph[0] == 0 and graph[1].splitlines()[-1] == "1",
        )
        harness.sql(server_db, "SELECT dolt_checkout('main');")
        if change_refs:
            harness.check(
                "tag GC retry preserves unrelated branch",
                harness.sql(
                    server_db,
                    "SELECT count(*) FROM dolt_branches WHERE name='gc_peer';",
                )[1]
                == "1",
            )

    harness.sql(client, "SELECT dolt_tag('raced_tag');")
    harness.state.update(put_sql="SELECT dolt_tag('raced_tag');", puts=0)
    result = harness.sql(
        client, "SELECT dolt_push('origin','raced_tag');", allow_error=True
    )
    harness.check(
        "tag retry refuses a concurrent target change",
        result[0] != 0 and harness.state["puts"] == 1,
    )
    harness.check(
        "concurrent target tag survives",
        harness.sql(
            server_db,
            "SELECT dolt_hashof('raced_tag')=dolt_hashof('main');",
        )[1]
        == "1",
    )


def _run_delete_and_same_branch_races(harness, client):
    server_db = harness.server_db
    result, reads = harness.push(
        client,
        "SELECT dolt_push('origin',':feature');",
        "UPDATE t SET v='delete peer' WHERE id=1;",
    )
    harness.check(
        "delete push succeeds despite unrelated peer write",
        result == (0, "0") and reads == 1,
    )
    harness.check(
        "delete push preserves peer write",
        harness.sql(server_db, "SELECT v FROM t WHERE id=1;")[1] == "delete peer",
    )
    harness.check(
        "only the target branch is deleted",
        harness.sql(
            server_db,
            "SELECT count(*) FROM dolt_branches WHERE name='feature';",
        )[1]
        == "0",
    )

    for branch, flag in (
        ("race", ""),
        ("race_force", ",'--force'"),
        ("race_lease", ",'--force-with-lease'"),
    ):
        harness.sql(
            client,
            "SELECT dolt_checkout('-b','%s'); SELECT dolt_push('origin','%s'); "
            "INSERT INTO t(v) VALUES('local race'); SELECT dolt_commit('-am','local race');"
            % (branch, branch),
        )
        peer = "SELECT dolt_checkout('%s'); INSERT INTO t(v) VALUES('peer race'); "
        peer = peer % branch + "SELECT dolt_commit('-am','peer race');"
        command = "SELECT dolt_push('origin','%s'%s);" % (branch, flag)
        result, _reads = harness.push(client, command, peer, once=True)
        if branch == "race_lease":
            harness.check(
                "same-branch advance invalidates the push lease",
                result[0] != 0 and "stale info" in result[1],
            )
        else:
            harness.check(
                "same-branch advance refuses push even with force",
                result[0] != 0,
            )
        harness.check(
            "same-branch peer commit survives",
            harness.sql(
                server_db + "/" + branch, "SELECT message FROM dolt_log LIMIT 1;"
            )[1]
            == "peer race",
        )

    harness.sql(
        client,
        "SELECT dolt_checkout('-b','dirty'); SELECT dolt_push('origin','dirty'); "
        "INSERT INTO t(v) VALUES('local dirty'); SELECT dolt_commit('-am','local dirty');",
    )
    for force in (False, True):
        command = "SELECT dolt_push('origin','dirty'%s);" % (
            ",'--force'" if force else ""
        )
        result, _reads = harness.push(
            client,
            command,
            "SELECT dolt_checkout('dirty'); UPDATE t SET v='dirty peer' WHERE id=1;",
            once=True,
        )
        harness.check(
            "dirty target refuses push even with force", result[0] != 0
        )
        harness.check(
            "dirty target peer rows survive",
            harness.sql(server_db + "/dirty", "SELECT v FROM t WHERE id=1;")[1]
            == "dirty peer",
        )


def main():
    engine, url, server_db, scratch = sys.argv[1:]
    harness = _RaceHarness(engine, url, server_db)
    try:
        with tempfile.TemporaryDirectory(dir=scratch) as tmp:
            client = os.path.join(tmp, "client.db")
            if not _run_busy_main_feature_pushes(harness, client):
                return 1
            _run_tag_push_and_gc_races(harness, client)
            _run_delete_and_same_branch_races(harness, client)
            harness.check(
                "server integrity after conditional installs",
                harness.sql(server_db, "PRAGMA integrity_check;")[1] == "ok",
            )
    finally:
        harness.close()
    return bool(harness.failures)


if __name__ == "__main__":
    sys.exit(main())
