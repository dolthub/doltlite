
CREATE TABLE parent(id INT PRIMARY KEY, name TEXT NOT NULL);
CREATE TABLE child(id INT PRIMARY KEY, pid INT REFERENCES parent(id) ON DELETE CASCADE,
  x INT CHECK(x>=0), x2 INT GENERATED ALWAYS AS (x*2) STORED, xv INT GENERATED ALWAYS AS (x+1) VIRTUAL);
CREATE TABLE log_t(msg TEXT);
CREATE TRIGGER tr_ins AFTER INSERT ON child BEGIN INSERT INTO log_t VALUES('ins:'||NEW.id); END;
CREATE VIEW v_join AS SELECT parent.name, child.x2, child.xv FROM parent JOIN child ON parent.id=child.pid;
INSERT INTO parent VALUES(1,'p1'),(2,'p2');
INSERT INTO child(id,pid,x) VALUES(10,1,5),(11,2,7);
SELECT * FROM v_join;
ALTER TABLE parent ADD COLUMN extra TEXT DEFAULT 'ok';
DELETE FROM parent WHERE id=1;
SELECT * FROM child;
SELECT * FROM log_t;
