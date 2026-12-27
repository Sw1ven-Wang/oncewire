# THIS SCHEMA FILE IS FOR REFERENCE/DOCUMENTATION ONLY!
# DO NOT USE IT TO INITIALIZE THE DATABASE.
# Read installation instructions first.

# The following line will produce an intentional error.

'READ INSTALLATION INSTRUCTIONS!';

# The actual schema is below.

DROP DATABASE IF EXISTS tinode;

CREATE DATABASE tinode CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci;

USE tinode;


CREATE TABLE kvmeta(
	`key` VARCHAR(64),
	createdat DATETIME(3),
	`value` TEXT,
	PRIMARY KEY(`key`),
	INDEX kvmeta_createdat_key(createdat, `key`)
);

INSERT INTO kvmeta(`key`, `value`) VALUES("version", "119");

CREATE TABLE users(
	id 			BIGINT NOT NULL,
	createdat 	DATETIME(3) NOT NULL,
	updatedat 	DATETIME(3) NOT NULL,
	state 		SMALLINT NOT NULL DEFAULT 0,
	stateat 	DATETIME(3),
	access 		JSON,
	lastseen 	DATETIME,
	useragent 	VARCHAR(255) DEFAULT '',
	public 		JSON,
	tags		JSON, -- Denormalized array of tags

	PRIMARY KEY(id),
	INDEX users_state_stateat(state, stateat),
	INDEX users_lastseen_updatedat(lastseen, updatedat)
);

# Indexed user tags.
CREATE TABLE usertags(
	id 		INT NOT NULL AUTO_INCREMENT,
	userid 	BIGINT NOT NULL,
	tag 	VARCHAR(96) NOT NULL,

	PRIMARY KEY(id),
	FOREIGN KEY(userid) REFERENCES users(id),
	INDEX usertags_tag(tag),
	UNIQUE INDEX usertags_userid_tag(userid, tag)
);

# Indexed devices. Normalized into a separate table.
CREATE TABLE devices(
	id 			INT NOT NULL AUTO_INCREMENT,
	userid 		BIGINT NOT NULL,
	hash 		CHAR(16) NOT NULL,
	deviceid 	TEXT NOT NULL,
	platform	VARCHAR(32),
	lastseen 	DATETIME NOT NULL,
	lang 		VARCHAR(8),

	PRIMARY KEY(id),
	FOREIGN KEY(userid) REFERENCES users(id),
	UNIQUE INDEX devices_hash(hash)
);

# Authentication records for the basic authentication scheme.
CREATE TABLE auth(
	id 		INT NOT NULL AUTO_INCREMENT,
	uname	VARCHAR(32) NOT NULL,
	userid 	BIGINT NOT NULL,
	scheme	VARCHAR(16) NOT NULL,
	authlvl	SMALLINT NOT NULL,
	secret 	VARCHAR(255) NOT NULL,
	expires DATETIME,

	PRIMARY KEY(id),
	FOREIGN KEY(userid) REFERENCES users(id),
	UNIQUE INDEX auth_userid_scheme(userid, scheme),
	UNIQUE INDEX auth_uname (uname)
);


# Topics
CREATE TABLE topics(
	id			INT NOT NULL AUTO_INCREMENT,
	createdat 	DATETIME(3) NOT NULL,
	updatedat 	DATETIME(3) NOT NULL,
	touchedat 	DATETIME(3),
	state		SMALLINT NOT NULL DEFAULT 0,
	stateat		DATETIME(3),
	name		CHAR(25) NOT NULL,
	usebt		TINYINT DEFAULT 0,
	owner		BIGINT NOT NULL DEFAULT 0,
	access		JSON,
	seqid		INT NOT NULL DEFAULT 0,
	delid		INT DEFAULT 0,
	subcnt  INT DEFAULT 0,
	public	JSON,
	trusted	JSON,
	tags		JSON, -- Denormalized array of tags
	aux			JSON,

	PRIMARY KEY(id),
	UNIQUE INDEX topics_name (name),
	INDEX topics_owner(owner),
	INDEX topics_state_stateat(state, stateat),
	INDEX topics_name_state_seqid (name, state, seqid)
);

# Indexed topic tags.
CREATE TABLE topictags(
	id 		INT NOT NULL AUTO_INCREMENT,
	topic 	CHAR(25) NOT NULL,
	tag 	VARCHAR(96) NOT NULL,

	PRIMARY KEY(id),
	FOREIGN KEY(topic) REFERENCES topics(name),
	INDEX topictags_tag (tag),
	UNIQUE INDEX topictags_topic_tag(topic, tag)
);

# Subscriptions
CREATE TABLE subscriptions(
	id			INT NOT NULL AUTO_INCREMENT,
	createdat	DATETIME(3) NOT NULL,
	updatedat	DATETIME(3) NOT NULL,
	deletedat	DATETIME(3),
	userid		BIGINT NOT NULL,
	topic		CHAR(25) NOT NULL,
	delid		INT DEFAULT 0,
	recvseqid	INT DEFAULT 0,
	readseqid	INT DEFAULT 0,
	modewant	CHAR(8),
	modegiven	CHAR(8),
	private		JSON,

	PRIMARY KEY(id)	,
	FOREIGN KEY(userid) REFERENCES users(id),
	UNIQUE INDEX subscriptions_topic_userid(topic, userid),
	INDEX subscriptions_topic(topic),
	INDEX subscriptions_deletedat(deletedat),
	INDEX subscriptions_user_topic_deletedat ON subscriptions(userid, topic, deletedat)
);

# Messages
CREATE TABLE messages(
	id 			INT NOT NULL AUTO_INCREMENT,
	createdat 	DATETIME(3) NOT NULL,
	updatedat 	DATETIME(3) NOT NULL,
	deletedat 	DATETIME(3),
	delid 		INT DEFAULT 0,
	seqid 		INT NOT NULL,
	topic 		CHAR(25) NOT NULL,
	`from` 		BIGINT NOT NULL,
	head 		JSON,
	content 	JSON,
	notifyroute TINYINT NOT NULL DEFAULT 0,

	PRIMARY KEY(id),
	FOREIGN KEY(topic) REFERENCES topics(name),
	UNIQUE INDEX messages_topic_seqid (topic, seqid)
);

SOURCE notify.sql;

# Numbered publish requests. Keep entries when individual messages are deleted.
CREATE TABLE IF NOT EXISTS msgdedup(
	topic     CHAR(25) NOT NULL,
	userid    BIGINT NOT NULL,
	cmid      VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
	seqid     INT NOT NULL,
	hash      BINARY(32) NOT NULL,
	createdat DATETIME(3) NOT NULL,
	PRIMARY KEY(topic, userid, cmid),
	FOREIGN KEY(topic) REFERENCES topics(name) ON DELETE CASCADE,
	FOREIGN KEY(userid) REFERENCES users(id) ON DELETE CASCADE
) ENGINE=InnoDB;

# Deletion log
CREATE TABLE dellog(
	id			INT NOT NULL AUTO_INCREMENT,
	topic		CHAR(25) NOT NULL,
	deletedfor	BIGINT NOT NULL DEFAULT 0,
	delid		INT NOT NULL,
	low			INT NOT NULL,
	hi			INT NOT NULL,

	PRIMARY KEY(id),
	FOREIGN KEY(topic) REFERENCES topics(name),
	# For getting the list of deleted message ranges
	INDEX dellog_topic_delid_deletedfor(topic,delid,deletedfor),
	# Used when getting not-yet-deleted messages(messages LEFT JOIN dellog)
	INDEX dellog_topic_deletedfor_low_hi(topic,deletedfor,low,hi),
	# Used when deleting a user
	INDEX dellog_deletedfor(deletedfor)
);

# User credentials
CREATE TABLE credentials(
	id			INT NOT NULL AUTO_INCREMENT,
	createdat	DATETIME(3) NOT NULL,
	updatedat	DATETIME(3) NOT NULL,
	deletedat	DATETIME(3),
	method 		VARCHAR(16) NOT NULL,
	value		VARCHAR(128) NOT NULL,
	synthetic	VARCHAR(192) NOT NULL,
	userid 		BIGINT NOT NULL,
	resp		VARCHAR(255) NOT NULL,
	done		TINYINT NOT NULL DEFAULT 0,
	retries		INT NOT NULL DEFAULT 0,

	PRIMARY KEY(id),
	UNIQUE credentials_uniqueness(synthetic),
	FOREIGN KEY(userid) REFERENCES users(id),
);

# Records of uploaded files. Files themselves are stored elsewhere.
CREATE TABLE fileuploads(
	id				BIGINT NOT NULL,
	createdat	DATETIME(3) NOT NULL,
	updatedat	DATETIME(3) NOT NULL,
	userid		BIGINT,
	status		INT NOT NULL,
	mimetype	VARCHAR(255) NOT NULL,
	size			BIGINT NOT NULL,
	location	VARCHAR(2048) NOT NULL,
	etag			VARCHAR(128),

	PRIMARY KEY(id),
	INDEX fileuploads_status(status)
);

# Links between uploaded files and messages or topics.
CREATE TABLE filemsglinks(
	id			INT NOT NULL AUTO_INCREMENT,
	createdat	DATETIME(3) NOT NULL,
	fileid		BIGINT NOT NULL,
	msgid		INT,
	topic		CHAR(25),
	userid		BIGINT,

	PRIMARY KEY(id),
	FOREIGN KEY(fileid) REFERENCES fileuploads(id) ON DELETE CASCADE,
	FOREIGN KEY(msgid) REFERENCES messages(id) ON DELETE CASCADE,
	FOREIGN KEY(topic) REFERENCES topics(name) ON DELETE CASCADE,
	FOREIGN KEY(userid) REFERENCES users(id) ON DELETE CASCADE
);

# Resumable chunked file upload sessions.
CREATE TABLE IF NOT EXISTS chunkuploads(
	id         CHAR(11) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
	userid     BIGINT NOT NULL,
	clientkey  VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
	topic      CHAR(25) NOT NULL,
	name       VARCHAR(255) NOT NULL,
	mimetype   VARCHAR(255) NOT NULL,
	size       BIGINT NOT NULL,
	chunksize  BIGINT NOT NULL,
	chunks     INT NOT NULL,
	sha256     CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
	state      VARCHAR(16) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
	fileid     BIGINT DEFAULT NULL,
	fileurl    VARCHAR(512) DEFAULT NULL,
	mergeepoch INT NOT NULL DEFAULT 0,
	mergeuntil DATETIME(3) DEFAULT NULL,
	createdat  DATETIME(3) NOT NULL,
	updatedat  DATETIME(3) NOT NULL,
	expiresat  DATETIME(3) NOT NULL,
	PRIMARY KEY(id),
	UNIQUE INDEX chunkuploads_userid_clientkey(userid, clientkey),
	INDEX chunkuploads_userid_state_expiresat(userid, state, expiresat),
	INDEX chunkuploads_state_expiresat(state, expiresat),
	FOREIGN KEY(userid) REFERENCES users(id) ON DELETE CASCADE
) ENGINE=InnoDB;

# Committed chunks of a chunked upload session.
CREATE TABLE IF NOT EXISTS chunkparts(
	uploadid  CHAR(11) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
	chunkidx  INT NOT NULL,
	size      BIGINT NOT NULL,
	sha256    CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
	createdat DATETIME(3) NOT NULL,
	PRIMARY KEY(uploadid, chunkidx),
	FOREIGN KEY(uploadid) REFERENCES chunkuploads(id) ON DELETE CASCADE
) ENGINE=InnoDB;
