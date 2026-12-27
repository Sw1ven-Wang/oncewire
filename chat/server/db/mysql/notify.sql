CREATE TABLE IF NOT EXISTS notify_outbox (
  msgid INT NOT NULL PRIMARY KEY,
  instance VARCHAR(40) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  seqid INT NOT NULL,
  topic CHAR(25) NOT NULL,
  sender BIGINT NOT NULL,
  recipient BIGINT NOT NULL,
  online TINYINT NOT NULL,
  shard TINYINT UNSIGNED NOT NULL,
  createdat DATETIME(3) NOT NULL,
  expiresat DATETIME(3) NOT NULL,
  publishedat DATETIME(3),
  plannedat DATETIME(3),
  canceled TINYINT NOT NULL DEFAULT 0,
  reason VARCHAR(24) CHARACTER SET ascii NOT NULL DEFAULT '',
  purgeat DATETIME(3),
  UNIQUE KEY eventid(instance,seqid),
  KEY pending(shard,canceled,publishedat,msgid),
  KEY unpublished(canceled,publishedat,createdat),
  KEY unplanned(plannedat,publishedat),
  KEY expires(purgeat,expiresat)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS notify_tasks (
  msgid INT NOT NULL,
  userid BIGINT NOT NULL,
  device CHAR(16) NOT NULL,
  state VARCHAR(12) CHARACTER SET ascii NOT NULL DEFAULT 'ready',
  reason VARCHAR(24) CHARACTER SET ascii NOT NULL DEFAULT '',
  attempts INT NOT NULL DEFAULT 0,
  due DATETIME(3) NOT NULL,
  owner CHAR(32) CHARACTER SET ascii NOT NULL DEFAULT '',
  finishedat DATETIME(3),
  PRIMARY KEY(msgid,device),
  KEY runnable(state,due),
  FOREIGN KEY(msgid) REFERENCES notify_outbox(msgid) ON DELETE CASCADE
) ENGINE=InnoDB;
