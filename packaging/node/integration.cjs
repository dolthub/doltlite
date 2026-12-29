"use strict"

const assert = require("node:assert/strict")
const { spawn } = require("node:child_process")
const fs = require("node:fs")
const os = require("node:os")
const path = require("node:path")
const { DatabaseSync } = require("@dolthub/doltlite")

const CHUNK_STORE_MAGIC = 0x444c5443
const CHUNK_MANIFEST_SIZE = 168
const CS_MANIFEST_NEXT_OFF_OFF = 52
const CS_MANIFEST_WAL_OFFSET_OFF = 84
const CS_WAL_TAG_CHUNK = 0x01
const CS_WAL_TAG_ROOT = 0x02
const CS_WAL_CHUNK_LEN_OFF = 21
const CS_WAL_CHUNK_HDR_SIZE = 25

function forceGc() {
  if (typeof Bun !== "undefined" && typeof Bun.gc === "function") {
    Bun.gc(true)
  } else if (typeof global.gc === "function") {
    global.gc()
  }
}

function sleep(ms) {
  return new Promise(resolve => setTimeout(resolve, ms))
}

function lastSealedWalRootEnd(filename) {
  const buf = fs.readFileSync(filename)
  assert.ok(buf.length >= CHUNK_MANIFEST_SIZE, "chunk store shorter than manifest")
  assert.equal(buf.readUInt32LE(0), CHUNK_STORE_MAGIC, "expected DLTC manifest magic")
  let pos = Number(buf.readBigInt64LE(CS_MANIFEST_WAL_OFFSET_OFF))
  assert.ok(pos >= CHUNK_MANIFEST_SIZE, "invalid walOffset in manifest")
  let lastRootEnd = -1
  while (pos < buf.length) {
    const tag = buf[pos]
    if (tag === CS_WAL_TAG_CHUNK) {
      if (pos + CS_WAL_CHUNK_HDR_SIZE > buf.length) break
      const len = buf.readUInt32LE(pos + CS_WAL_CHUNK_LEN_OFF)
      if (pos + CS_WAL_CHUNK_HDR_SIZE + len > buf.length) break
      pos += CS_WAL_CHUNK_HDR_SIZE + len
    } else if (tag === CS_WAL_TAG_ROOT) {
      const rootEnd = pos + 1 + CHUNK_MANIFEST_SIZE
      if (rootEnd > buf.length) break
      if (buf.readUInt32LE(pos + 1) !== CHUNK_STORE_MAGIC) break
      lastRootEnd = rootEnd
      const nextOff = Number(buf.readBigInt64LE(pos + 1 + CS_MANIFEST_NEXT_OFF_OFF))
      pos = nextOff > rootEnd ? nextOff : rootEnd
    } else if (tag === 0) {
      break
    } else {
      break
    }
  }
  assert.ok(lastRootEnd > CHUNK_MANIFEST_SIZE, "expected at least one sealed WAL root")
  return lastRootEnd
}

function zeroFirstChunkBodyAt(filename, chunkOff) {
  const buf = fs.readFileSync(filename)
  assert.equal(buf[chunkOff], CS_WAL_TAG_CHUNK, "expected chunk record at commit start")
  const len = buf.readUInt32LE(chunkOff + CS_WAL_CHUNK_LEN_OFF)
  assert.ok(len > 0 && chunkOff + CS_WAL_CHUNK_HDR_SIZE + len <= buf.length, "invalid chunk body length")
  buf.fill(0, chunkOff + CS_WAL_CHUNK_HDR_SIZE, chunkOff + CS_WAL_CHUNK_HDR_SIZE + len)
  fs.writeFileSync(filename, buf)
}

async function testRepeatedOpenCommitClose(dir) {
  const filename = path.join(dir, "open-commit-close.db")
  const db = new DatabaseSync(filename)
  try {
    db.exec("CREATE TABLE cycles(id INTEGER PRIMARY KEY, val TEXT)")
    db.prepare("SELECT dolt_commit('-Am', 'init')").get()
  } finally {
    db.close()
  }

  const cycles = 40
  for (let i = 1; i <= cycles; ++i) {
    const conn = new DatabaseSync(filename)
    try {
      conn.prepare("INSERT INTO cycles VALUES (?, ?)").run(i, `v-${i}`)
      conn.prepare("SELECT dolt_commit('-Am', ?)").get(`c-${i}`)
      assert.deepEqual(conn.prepare("SELECT count(*) AS n FROM cycles").all(), [{ n: i }])
    } finally {
      conn.close()
    }
    await new Promise(resolve => setImmediate(resolve))
    forceGc()
  }

  const check = new DatabaseSync(filename)
  try {
    assert.deepEqual(check.prepare("SELECT count(*) AS n FROM cycles").all(), [{ n: cycles }])
    const logCount = check.prepare("SELECT count(*) AS n FROM dolt_log").get()
    assert.equal(logCount.n, cycles + 2)
    assert.deepEqual(check.prepare("PRAGMA integrity_check").all(), [{ integrity_check: "ok" }])
  } finally {
    check.close()
  }
}

function testTableNameCollisions(dir) {
  const filename = path.join(dir, "table-collisions.db")
  const db = new DatabaseSync(filename)
  try {
    assert.throws(() => db.prepare("SELECT * FROM dolt_diff_stat").all(), /requires from_ref and to_ref/)
    assert.throws(() => db.prepare("SELECT * FROM dolt_diff_summary").all(), /requires from_ref and to_ref/)

    db.exec(`
      CREATE TABLE stat(id INTEGER PRIMARY KEY, v TEXT);
      INSERT INTO stat VALUES (1, 'a');
      CREATE TABLE summary(id INTEGER PRIMARY KEY, v TEXT);
      INSERT INTO summary VALUES (10, 'x');
    `)
    db.prepare("SELECT dolt_commit('-Am', 'c1')").get()

    db.exec(`
      UPDATE stat SET v = 'b' WHERE id = 1;
      INSERT INTO summary VALUES (20, 'y');
    `)
    db.prepare("SELECT dolt_commit('-Am', 'c2')").get()

    assert.deepEqual(
      db.prepare("SELECT diff_type, to_id, to_v FROM dolt_diff_stat WHERE diff_type = 'modified'").all(),
      [{ diff_type: "modified", to_id: 1, to_v: "b" }]
    )
    assert.deepEqual(
      db.prepare("SELECT rows_modified FROM dolt_diff_stat('HEAD~1', 'HEAD') WHERE table_name = 'stat'").all(),
      [{ rows_modified: 1 }]
    )
    assert.deepEqual(
      db.prepare("SELECT diff_type, to_id, to_v FROM dolt_diff_summary WHERE to_id = 20").all(),
      [{ diff_type: "added", to_id: 20, to_v: "y" }]
    )
    assert.deepEqual(
      db.prepare("SELECT diff_type, data_change FROM dolt_diff_summary('HEAD~1', 'HEAD') WHERE to_table_name = 'summary'").all(),
      [{ diff_type: "modified", data_change: 1 }]
    )
    assert.deepEqual(
      db.prepare("SELECT table_name, data_change FROM dolt_diff WHERE commit_hash = (SELECT commit_hash FROM dolt_log LIMIT 1) ORDER BY table_name").all(),
      [
        { table_name: "stat", data_change: 1 },
        { table_name: "summary", data_change: 1 },
      ]
    )
    assert.deepEqual(
      db.prepare("SELECT table_name, rows_added, rows_modified FROM dolt_diff_stat('HEAD~1', 'HEAD') ORDER BY table_name").all(),
      [
        { table_name: "stat", rows_added: 0, rows_modified: 1 },
        { table_name: "summary", rows_added: 1, rows_modified: 0 },
      ]
    )
    assert.deepEqual(
      db.prepare("SELECT rows_modified FROM dolt_diff_stat('HEAD~1', 'HEAD', 'stat')").all(),
      [{ rows_modified: 1 }]
    )
    assert.deepEqual(
      db.prepare("SELECT to_table_name, diff_type, data_change FROM dolt_diff_summary('HEAD~1', 'HEAD', 'summary')").all(),
      [{ to_table_name: "summary", diff_type: "modified", data_change: 1 }]
    )
    assert.deepEqual(
      db.prepare("SELECT diff_type, from_v, to_v FROM dolt_diff_stat WHERE to_id = 1 AND diff_type = 'modified'").all(),
      [{ diff_type: "modified", from_v: "a", to_v: "b" }]
    )
    db.exec("DROP TABLE stat")
    assert.throws(() => db.prepare("SELECT * FROM dolt_diff_stat").all(), /requires from_ref and to_ref/)
    assert.deepEqual(db.prepare("PRAGMA integrity_check").all(), [{ integrity_check: "ok" }])
  } finally {
    db.close()
  }
}

async function testConcurrentReaderAndBusyTimeout(dir) {
  const filename = path.join(dir, "concurrent-busy.db")
  const seed = new DatabaseSync(filename)
  try {
    seed.exec("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES (1, 'base')")
    seed.prepare("SELECT dolt_commit('-Am', 'base')").get()
  } finally {
    seed.close()
  }

  // Part 1: Reader holds an active read transaction while a writer commits with busy_timeout.
  const reader = new DatabaseSync(filename)
  try {
    reader.exec("PRAGMA busy_timeout = 5000")
    reader.exec("BEGIN")
    assert.deepEqual(reader.prepare("SELECT count(*) AS n FROM t").all(), [{ n: 1 }])

    const writer = new DatabaseSync(filename)
    try {
      writer.exec("PRAGMA busy_timeout = 5000")
      writer.exec("INSERT INTO t VALUES (2, 'concurrent-writer')")
      writer.prepare("SELECT dolt_commit('-Am', 'writer-commit')").get()
    } finally {
      writer.close()
    }

    // Reader retains snapshot isolation until its read transaction finishes.
    assert.deepEqual(reader.prepare("SELECT count(*) AS n FROM t").all(), [{ n: 1 }])
    reader.exec("COMMIT")
    assert.deepEqual(reader.prepare("SELECT count(*) AS n FROM t").all(), [{ n: 2 }])
  } finally {
    reader.close()
  }

  // Part 2: Cross-process write lock contention respects PRAGMA busy_timeout without SQLITE_BUSY_SNAPSHOT.
  const readyFile = path.join(dir, "holder.ready")
  const child = spawn(process.execPath, [__filename, "--hold-write", filename, readyFile], {
    stdio: ["ignore", "pipe", "pipe"],
  })
  let childStderr = ""
  child.stderr.on("data", chunk => { childStderr += chunk.toString() })

  const deadline = Date.now() + 10000
  while (!fs.existsSync(readyFile)) {
    if (child.exitCode !== null) {
      throw new Error(`holder child exited early (${child.exitCode}): ${childStderr}`)
    }
    if (Date.now() > deadline) {
      child.kill()
      throw new Error("timed out waiting for write-lock holder child")
    }
    await sleep(10)
  }

  const contender = new DatabaseSync(filename)
  try {
    contender.exec("PRAGMA busy_timeout = 5000")
    contender.exec("INSERT INTO t VALUES (4, 'parent-after-wait')")
    contender.prepare("SELECT dolt_commit('-Am', 'parent-commit')").get()
  } finally {
    contender.close()
  }

  const exitCode = await new Promise((resolve, reject) => {
    if (child.exitCode !== null) return resolve(child.exitCode)
    child.on("error", reject)
    child.on("close", resolve)
  })
  assert.equal(exitCode, 0, `holder child failed: ${childStderr}`)

  const verify = new DatabaseSync(filename)
  try {
    assert.deepEqual(
      verify.prepare("SELECT id FROM t ORDER BY id").all(),
      [{ id: 1 }, { id: 2 }, { id: 3 }, { id: 4 }]
    )
    assert.deepEqual(verify.prepare("PRAGMA integrity_check").all(), [{ integrity_check: "ok" }])
  } finally {
    verify.close()
  }
}

function testTornLastCommitRecovery(dir) {
  const base = path.join(dir, "torn-base.db")
  const work = path.join(dir, "torn-work.db")

  const db = new DatabaseSync(base)
  let beforeEnd
  try {
    db.exec(`
      CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
      INSERT INTO t VALUES (1, hex(randomblob(2000)));
    `)
    beforeEnd = lastSealedWalRootEnd(base)
    db.exec("INSERT INTO t VALUES (2, hex(randomblob(2000)))")
    // Snapshot BEFORE close so no clean-close marker confirms commit 2.
    fs.copyFileSync(base, work)
  } finally {
    db.close()
  }

  // Zero the first chunk body of commit 2 while leaving its sealed root intact.
  zeroFirstChunkBodyAt(work, beforeEnd)

  const recovered = new DatabaseSync(work)
  try {
    assert.deepEqual(recovered.prepare("SELECT id FROM t ORDER BY id").all(), [{ id: 1 }])
    assert.deepEqual(recovered.prepare("PRAGMA integrity_check").all(), [{ integrity_check: "ok" }])
    recovered.exec("INSERT INTO t VALUES (3, 'after-recovery')")
  } finally {
    recovered.close()
  }

  const reopened = new DatabaseSync(work)
  try {
    assert.deepEqual(reopened.prepare("SELECT id FROM t ORDER BY id").all(), [{ id: 1 }, { id: 3 }])
    assert.deepEqual(reopened.prepare("PRAGMA integrity_check").all(), [{ integrity_check: "ok" }])
  } finally {
    reopened.close()
  }
}

async function runWriteHolder(filename, readyFile) {
  const db = new DatabaseSync(filename)
  try {
    db.exec("PRAGMA busy_timeout = 5000")
    db.exec("BEGIN IMMEDIATE")
    db.exec("INSERT INTO t VALUES (3, 'child-holder')")
    fs.writeFileSync(readyFile, "ready")
    await sleep(250)
    db.exec("COMMIT")
    db.prepare("SELECT dolt_commit('-Am', 'child-commit')").get()
  } finally {
    db.close()
  }
}

async function main() {
  if (process.argv[2] === "--hold-write") {
    await runWriteHolder(process.argv[3], process.argv[4])
    return
  }

  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "doltlite-node-int-"))
  try {
    await testRepeatedOpenCommitClose(dir)
    testTableNameCollisions(dir)
    await testConcurrentReaderAndBusyTimeout(dir)
    testTornLastCommitRecovery(dir)
  } finally {
    fs.rmSync(dir, { recursive: true, force: true, maxRetries: 10 })
  }
}

main().catch(error => {
  console.error(error)
  process.exitCode = 1
})
