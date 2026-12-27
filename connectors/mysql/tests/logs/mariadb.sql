SET NAMES utf8mb4;
SET time_zone = '+00:00', sql_mode = 'NO_ENGINE_SUBSTITUTION', timestamp = 1700000000;
CREATE TABLE t (
  id int PRIMARY KEY, i1 tinyint, i2 smallint unsigned, i3 mediumint, i8 bigint unsigned,
  d decimal(20,5), f float, g double, b bit(11), y year, da date, ti time(3), dt datetime(6),
  ts timestamp(1) NULL, c char(5), v varchar(300) CHARACTER SET latin1, x text, bi binary(4),
  bl blob, e enum('one','two'), s set('a','b','c'), j json, p point);
INSERT INTO t VALUES (1, -128, 65535, -8388608, 18446744073709551615, -123456789012345.00001, 1.5,
  -2.5e300, 1025, 1901, '1000-01-01', '-838:59:59', '9999-12-31 23:59:59.999999',
  '1970-01-01 00:00:01.5', 'x', 'é€', 'text', 0x01, 0x00ff, 'two', 'a,c',
  '{"a": [1, "b", null, true, 2.5], "bb": {"c": -70000}}', ST_GeomFromText('POINT(1 2)'));
INSERT INTO t (id) VALUES (2);
UPDATE t SET ti = '-00:00:00.001', v = repeat('é', 260), y = 0, da = '0000-00-00', i1 = 127 WHERE id = 1;
UPDATE t SET id = 3 WHERE id = 2;
CREATE TABLE u (id int PRIMARY KEY, v varchar(10));
BEGIN;
INSERT INTO u VALUES (1, 'a'), (2, 'b');
SAVEPOINT s;
INSERT INTO u VALUES (3, 'c');
ROLLBACK TO s;
INSERT INTO u VALUES (4, 'd');
COMMIT;
ALTER TABLE u ADD w int DEFAULT 7 AFTER id;
UPDATE u SET v = 'z' WHERE id = 1;
XA START 'one', 'two', 7;
INSERT INTO u VALUES (5, 5, 'e');
XA END 'one', 'two', 7;
XA PREPARE 'one', 'two', 7;
XA COMMIT 'one', 'two', 7;
XA START 'three';
DELETE FROM u;
XA END 'three';
XA PREPARE 'three';
XA ROLLBACK 'three';
CREATE TABLE m (id uuid PRIMARY KEY, a inet4, c varchar(200) COMPRESSED, d text COMPRESSED);
INSERT INTO m VALUES ('123e4567-e89b-12d3-a456-426655440000', '1.2.3.4', repeat('c', 200), 'd');
SET GLOBAL log_bin_compress = ON;
UPDATE u SET v = repeat('y', 10);
