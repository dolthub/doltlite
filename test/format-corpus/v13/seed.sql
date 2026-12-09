PRAGMA foreign_keys=ON;

CREATE TABLE deep(
  id INTEGER PRIMARY KEY,
  grp TEXT COLLATE NOCASE NOT NULL,
  score REAL NOT NULL,
  payload BLOB NOT NULL,
  label TEXT GENERATED ALWAYS AS (grp || ':' || id) STORED,
  CHECK(score >= 0)
) STRICT;
CREATE INDEX deep_grp_score ON deep(grp COLLATE NOCASE DESC, score, id);
CREATE INDEX deep_score_partial ON deep(score DESC) WHERE id % 2 = 0;
WITH RECURSIVE seq(x) AS (
  VALUES(1)
  UNION ALL
  SELECT x + 1 FROM seq WHERE x < 20000
)
INSERT INTO deep(id, grp, score, payload)
SELECT x, printf('group-%03d', x % 101), x / 10.0,
       CAST(printf('payload-%08d-abcdefghijklmnopqrstuvwxyz', x) AS BLOB)
FROM seq;

CREATE TABLE keyed(
  a TEXT COLLATE NOCASE,
  b BLOB,
  v REAL,
  PRIMARY KEY(a DESC, b)
) WITHOUT ROWID;
INSERT INTO keyed VALUES
  ('Alpha', x'00ff', 1.5),
  ('beta', x'1020', -2.25),
  ('gamma', x'ff00', 3.75);

CREATE TABLE seq(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  note TEXT NOT NULL
);
INSERT INTO seq(note) VALUES('first'), ('second'), ('third');
DELETE FROM seq WHERE id = 2;

CREATE TABLE generated_values(
  id INTEGER PRIMARY KEY,
  base INT NOT NULL,
  stored INT GENERATED ALWAYS AS (base * 2) STORED,
  virtual INT GENERATED ALWAYS AS (base + 1) VIRTUAL
);
INSERT INTO generated_values(id, base) VALUES(1, 5), (2, 9);

CREATE TABLE parent(
  id INTEGER PRIMARY KEY,
  code TEXT NOT NULL UNIQUE
);
CREATE TABLE child(
  id INTEGER PRIMARY KEY,
  parent_code TEXT REFERENCES parent(code),
  note TEXT DEFAULT 'child'
);
INSERT INTO parent VALUES(1, 'p-one'), (2, 'p-two');
INSERT INTO child VALUES(1, 'p-one', 'valid');
CREATE TABLE branch_data(id INTEGER PRIMARY KEY, note TEXT);
INSERT INTO branch_data VALUES(1, 'base');

CREATE TABLE audit(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  deep_id INTEGER NOT NULL,
  old_payload BLOB NOT NULL,
  new_payload BLOB NOT NULL
);
CREATE TRIGGER deep_audit AFTER UPDATE OF payload ON deep
BEGIN
  INSERT INTO audit(deep_id, old_payload, new_payload)
  VALUES(old.id, old.payload, new.payload);
END;
CREATE VIEW deep_even AS
SELECT id, label, score FROM deep WHERE id % 2 = 0;

CREATE TABLE long_values(id INTEGER PRIMARY KEY, body BLOB, tail TEXT);
INSERT INTO long_values VALUES
  (1, CAST(printf('%05000d', 7) AS BLOB), 'after-5000'),
  (2, zeroblob(100000), 'after-zero'),
  (3, CAST(printf('%040000d', 9) AS BLOB), 'after-40000');
CREATE TABLE before_rename(id INTEGER PRIMARY KEY, note TEXT);
INSERT INTO before_rename VALUES(1, 'kept');
CREATE TABLE wide_catalog_01(id INTEGER PRIMARY KEY, v TEXT);
CREATE TABLE wide_catalog_02(id INTEGER PRIMARY KEY, v TEXT);
CREATE TABLE wide_catalog_03(id INTEGER PRIMARY KEY, v TEXT);
CREATE TABLE wide_catalog_04(id INTEGER PRIMARY KEY, v TEXT);
CREATE TABLE wide_catalog_05(id INTEGER PRIMARY KEY, v TEXT);
CREATE TABLE wide_catalog_06(id INTEGER PRIMARY KEY, v TEXT);
CREATE TABLE wide_catalog_07(id INTEGER PRIMARY KEY, v TEXT);
CREATE TABLE wide_catalog_08(id INTEGER PRIMARY KEY, v TEXT);
CREATE TABLE wide_catalog_09(id INTEGER PRIMARY KEY, v TEXT);
CREATE TABLE wide_catalog_10(id INTEGER PRIMARY KEY, v TEXT);
CREATE TABLE wide_catalog_11(id INTEGER PRIMARY KEY, v TEXT);
CREATE TABLE wide_catalog_12(id INTEGER PRIMARY KEY, v TEXT);
CREATE TABLE wide_catalog_13(id INTEGER PRIMARY KEY, v TEXT);
CREATE TABLE wide_catalog_14(id INTEGER PRIMARY KEY, v TEXT);
CREATE TABLE wide_catalog_15(id INTEGER PRIMARY KEY, v TEXT);
CREATE TABLE wide_catalog_16(id INTEGER PRIMARY KEY, v TEXT);
CREATE TABLE wide_catalog_17(id INTEGER PRIMARY KEY, v TEXT);
CREATE TABLE wide_catalog_18(id INTEGER PRIMARY KEY, v TEXT);
CREATE TABLE wide_catalog_19(id INTEGER PRIMARY KEY, v TEXT);
CREATE TABLE wide_catalog_20(id INTEGER PRIMARY KEY, v TEXT);
CREATE TABLE wide_catalog_21(id INTEGER PRIMARY KEY, v TEXT);
CREATE TABLE wide_catalog_22(id INTEGER PRIMARY KEY, v TEXT);
CREATE TABLE wide_catalog_23(id INTEGER PRIMARY KEY, v TEXT);
CREATE TABLE wide_catalog_24(id INTEGER PRIMARY KEY, v TEXT);
CREATE TABLE wide_catalog_25(id INTEGER PRIMARY KEY, v TEXT);
CREATE TABLE wide_catalog_26(id INTEGER PRIMARY KEY, v TEXT);
CREATE TABLE wide_catalog_27(id INTEGER PRIMARY KEY, v TEXT);
CREATE TABLE wide_catalog_28(id INTEGER PRIMARY KEY, v TEXT);
CREATE TABLE wide_catalog_29(id INTEGER PRIMARY KEY, v TEXT);
CREATE TABLE wide_catalog_30(id INTEGER PRIMARY KEY, v TEXT);
CREATE TABLE wide_catalog_31(id INTEGER PRIMARY KEY, v TEXT);
CREATE TABLE wide_catalog_32(id INTEGER PRIMARY KEY, v TEXT);
CREATE TABLE wide_catalog_33(id INTEGER PRIMARY KEY, v TEXT);
CREATE TABLE wide_catalog_34(id INTEGER PRIMARY KEY, v TEXT);
CREATE TABLE wide_catalog_35(id INTEGER PRIMARY KEY, v TEXT);
CREATE TABLE wide_catalog_36(id INTEGER PRIMARY KEY, v TEXT);
CREATE TABLE wide_catalog_37(id INTEGER PRIMARY KEY, v TEXT);
CREATE TABLE wide_catalog_38(id INTEGER PRIMARY KEY, v TEXT);
CREATE TABLE wide_catalog_39(id INTEGER PRIMARY KEY, v TEXT);
CREATE TABLE wide_catalog_40(id INTEGER PRIMARY KEY, v TEXT);
CREATE TABLE wide_catalog_41(id INTEGER PRIMARY KEY, v TEXT);
CREATE TABLE wide_catalog_42(id INTEGER PRIMARY KEY, v TEXT);
CREATE TABLE wide_catalog_43(id INTEGER PRIMARY KEY, v TEXT);
CREATE TABLE wide_catalog_44(id INTEGER PRIMARY KEY, v TEXT);
CREATE TABLE wide_catalog_45(id INTEGER PRIMARY KEY, v TEXT);
CREATE TABLE wide_catalog_46(id INTEGER PRIMARY KEY, v TEXT);
CREATE TABLE wide_catalog_47(id INTEGER PRIMARY KEY, v TEXT);
CREATE TABLE wide_catalog_48(id INTEGER PRIMARY KEY, v TEXT);
CREATE TABLE wide_catalog_49(id INTEGER PRIMARY KEY, v TEXT);
CREATE TABLE wide_catalog_50(id INTEGER PRIMARY KEY, v TEXT);
CREATE TABLE wide_catalog_51(id INTEGER PRIMARY KEY, v TEXT);
CREATE TABLE wide_catalog_52(id INTEGER PRIMARY KEY, v TEXT);
CREATE TABLE wide_catalog_53(id INTEGER PRIMARY KEY, v TEXT);
CREATE TABLE wide_catalog_54(id INTEGER PRIMARY KEY, v TEXT);
CREATE TABLE wide_catalog_55(id INTEGER PRIMARY KEY, v TEXT);
CREATE TABLE wide_catalog_56(id INTEGER PRIMARY KEY, v TEXT);
CREATE TABLE wide_catalog_57(id INTEGER PRIMARY KEY, v TEXT);
CREATE TABLE wide_catalog_58(id INTEGER PRIMARY KEY, v TEXT);
CREATE TABLE wide_catalog_59(id INTEGER PRIMARY KEY, v TEXT);
CREATE TABLE wide_catalog_60(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO wide_catalog_37 VALUES(37, 'in a segment');
CREATE TABLE added_default(id INTEGER PRIMARY KEY, note TEXT);
INSERT INTO added_default VALUES(1, 'short'), (2, 'explicit');
ALTER TABLE added_default ADD COLUMN level INT NOT NULL DEFAULT 7;
UPDATE added_default SET level=9 WHERE id=2;
INSERT INTO added_default VALUES(3, 'written', 7);

CREATE VIRTUAL TABLE docs USING fts5(title, body);
INSERT INTO docs VALUES
  ('format', 'content addressed prolly tree storage'),
  ('history', 'branch commit merge diff rebase');

SELECT dolt_commit('-A', '-m', 'v13 comprehensive base',
                   '--author', 'Format Writer <format@example.com>');
SELECT dolt_tag('v13-base', '-m', 'annotated format baseline',
                '--author', 'Format Tagger <tagger@example.com>');
SELECT dolt_remote('add', 'origin',
                   '@REMOTE_URI@');
SELECT dolt_push('origin', 'main');
SELECT dolt_fetch('origin', 'main');

SELECT dolt_checkout('-b', 'feature');
INSERT INTO branch_data VALUES(2, 'feature');
CREATE TABLE feature_only(id TEXT PRIMARY KEY, note TEXT) WITHOUT ROWID;
INSERT INTO feature_only VALUES('feature', 'branch catalog');
ALTER TABLE before_rename RENAME TO after_rename;
SELECT dolt_commit('-A', '-m', 'v13 feature',
                   '--author', 'Feature Writer <feature@example.com>');

SELECT dolt_checkout('main');
INSERT INTO branch_data VALUES(3, 'main');
UPDATE deep SET payload = x'deadbeef' WHERE id IN (30, 40);
CREATE TABLE main_only(id INTEGER PRIMARY KEY, note TEXT);
INSERT INTO main_only VALUES(1, 'main catalog');
SELECT dolt_commit('-A', '-m', 'v13 main',
                   '--author', 'Main Writer <main@example.com>');
SELECT dolt_merge('feature');
SELECT dolt_tag('v13-merge', '-m', 'annotated merge result',
                '--author', 'Merge Tagger <merge@example.com>');
SELECT dolt_tag('v13-long', '-m', printf('%06000d', 5),
                '--author', 'Long Tagger <long@example.com>');

SELECT dolt_checkout('-b', 'workspace');
INSERT INTO deep(id, grp, score, payload)
VALUES(20001, 'staged', 2000.1, x'01020304');
SELECT dolt_add('deep');
UPDATE deep SET grp = 'working' WHERE id = 20001;
INSERT INTO deep(id, grp, score, payload)
VALUES(20002, 'unstaged', 2000.2, x'05060708');
SELECT dolt_checkout('main');

SELECT dolt_checkout('-b', 'violations');
PRAGMA foreign_keys=OFF;
INSERT INTO child VALUES(99, 'missing-parent', 'persisted violation');
PRAGMA foreign_keys=ON;
SELECT dolt_commit('-A', '-m', 'v13 violating head',
                   '--author', 'Violation Writer <violation@example.com>');
SELECT dolt_verify_constraints('--all');
SELECT dolt_checkout('main');

SELECT dolt_checkout('-b', 'rebase_source');
INSERT INTO deep(id, grp, score, payload)
VALUES(20003, 'rebase-source', 2000.3, x'090a0b0c');
SELECT dolt_commit('-A', '-m', 'v13 rebase source',
                   '--author', 'Rebase Writer <rebase@example.com>');
SELECT dolt_checkout('main');
INSERT INTO deep(id, grp, score, payload)
VALUES(20004, 'rebase-onto', 2000.4, x'0d0e0f10');
SELECT dolt_commit('-A', '-m', 'v13 rebase onto',
                   '--author', 'Main Writer <main@example.com>');
SELECT dolt_checkout('rebase_source');
SELECT dolt_rebase('-i', 'main');
