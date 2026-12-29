"use strict"

const assert = require("node:assert/strict")
const fs = require("node:fs")
const os = require("node:os")
const path = require("node:path")
const { DatabaseSync } = require("@dolthub/doltlite")

function forceGc() {
  if (typeof Bun !== "undefined" && typeof Bun.gc === "function") {
    Bun.gc(true)
  } else if (typeof global.gc === "function") {
    global.gc()
  }
}

async function main() {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "doltlite-open-close-"))
  const filename = path.join(dir, "test.db")
  const readIters = Number(process.env.DOLTLITE_OPEN_CLOSE_ITERS || 3000)
  const commitIters = Number(process.env.DOLTLITE_OPEN_COMMIT_CLOSE_ITERS || 50)
  try {
    const db = new DatabaseSync(filename)
    try {
      db.exec("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES (1, 'base')")
      db.prepare("SELECT dolt_commit('-Am', 'base')").get()
    } finally {
      db.close()
    }

    for (let i = 0; i < readIters; ++i) {
      const reader = new DatabaseSync(filename)
      try {
        assert.deepEqual(reader.prepare("SELECT count(*) AS n FROM t").all(), [{ n: 1 }])
      } finally {
        reader.close()
      }
      await new Promise(resolve => setImmediate(resolve))
      forceGc()
    }

    for (let i = 2; i <= commitIters + 1; ++i) {
      const writer = new DatabaseSync(filename)
      try {
        writer.prepare("INSERT INTO t VALUES (?, ?)").run(i, `row-${i}`)
        writer.prepare("SELECT dolt_commit('-Am', ?)").get(`commit-${i}`)
        assert.deepEqual(writer.prepare("SELECT count(*) AS n FROM t").all(), [{ n: i }])
      } finally {
        writer.close()
      }
      await new Promise(resolve => setImmediate(resolve))
      forceGc()
    }

    const verify = new DatabaseSync(filename)
    try {
      assert.deepEqual(verify.prepare("SELECT count(*) AS n FROM t").all(), [{ n: commitIters + 1 }])
      assert.deepEqual(verify.prepare("PRAGMA integrity_check").all(), [{ integrity_check: "ok" }])
    } finally {
      verify.close()
    }
  } finally {
    fs.rmSync(dir, { recursive: true, force: true, maxRetries: 10 })
  }
}

main().catch(error => {
  console.error(error)
  process.exitCode = 1
})
