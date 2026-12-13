CREATE TABLE p(id INT PRIMARY KEY, grp TEXT, val INT);
INSERT INTO p VALUES(1,'a',10),(2,'a',20),(3,'b',5),(4,'b',15),(5,'c',NULL);
WITH RECURSIVE cnt(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM cnt WHERE x<5)
SELECT cnt.x, p.grp, p.val,
       sum(p.val) OVER (PARTITION BY p.grp ORDER BY p.id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW),
       rank() OVER (ORDER BY p.val DESC)
FROM cnt LEFT JOIN p ON cnt.x=p.id
GROUP BY cnt.x, p.grp, p.val
HAVING cnt.x >= 1
ORDER BY cnt.x;
SELECT id FROM p WHERE val > 5 INTERSECT SELECT id FROM p WHERE grp IN ('a','b');
