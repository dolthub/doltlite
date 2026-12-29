"use strict"

const assert = require("node:assert/strict")
const fs = require("node:fs")
const os = require("node:os")
const path = require("node:path")
const { DatabaseSync } = require("@dolthub/doltlite")

async function main() {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "doltlite-bun-"))
  const filename = path.join(dir, "test.db")
  try {
    const db = new DatabaseSync(filename)
    try {
      db.exec("CREATE TABLE t(id INTEGER PRIMARY KEY); INSERT INTO t VALUES (1)")
      db.prepare("SELECT dolt_commit('-Am', 'base')").get()
    } finally {
      db.close()
    }

    for (let i = 0; i < 3000; ++i) {
      const reader = new DatabaseSync(filename)
      try {
        assert.deepEqual(reader.prepare("SELECT count(*) AS n FROM t").all(), [{ n: 1 }])
      } finally {
        reader.close()
      }
      await new Promise(resolve => setImmediate(resolve))
      Bun.gc(true)
    }
  } finally {
    fs.rmSync(dir, { recursive: true, force: true, maxRetries: 10 })
  }
}

main().catch(error => {
  console.error(error)
  process.exitCode = 1
})
