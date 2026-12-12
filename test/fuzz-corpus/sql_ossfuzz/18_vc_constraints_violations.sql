
CREATE TABLE p(id INT PRIMARY KEY);
CREATE TABLE c(id INT PRIMARY KEY, pid INT REFERENCES p(id));
INSERT INTO p VALUES(1),(2);
INSERT INTO c VALUES(10,1);
SELECT dolt_commit('-A','-m','base');
SELECT dolt_checkout('-b','br');
INSERT INTO c VALUES(11,2);
SELECT dolt_commit('-A','-m','add child');
SELECT dolt_checkout('main');
DELETE FROM p WHERE id=2;
SELECT dolt_commit('-A','-m','del parent');
SELECT dolt_merge('br');
SELECT dolt_verify_constraints();
SELECT * FROM dolt_constraint_violations;
SELECT * FROM dolt_constraint_violations_c;
