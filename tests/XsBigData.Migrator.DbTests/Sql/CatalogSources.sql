CREATE TABLE legacy_mirror.yo_companyinfo_tbl (
    id bigint PRIMARY KEY, name text, address text, contact text, phone text, briefintro text,
    state text, orderbit text, memo text, createtime timestamp
);
INSERT INTO legacy_mirror.yo_companyinfo_tbl (id, name, state) VALUES
    (11,'base-one','1'), (18,'base-disabled','2'), (24,'base-deleted','9'), (99,'base-outside','1');

CREATE TABLE legacy_mirror.yo_parcel_baseinfo_tbl (
    id bigint PRIMARY KEY, company_id bigint, bpname text, usage text, bpacreage double precision,
    centerlot text, centerlat text, ismonitor text, state text, orderbit text, memo text, createtime timestamp
);
INSERT INTO legacy_mirror.yo_parcel_baseinfo_tbl VALUES
    (21,11,'plot','rice',3,'bad','31.5','1','1','2',NULL,NULL),
    (22,99,'excluded plot',NULL,NULL,NULL,NULL,'0','1','0',NULL,NULL);

CREATE TABLE legacy_mirror.yw_d_deviceclass_tbl (
    id bigint PRIMARY KEY, classname text, class_parent_id bigint, dataunit text, orderbit text
);
INSERT INTO legacy_mirror.yw_d_deviceclass_tbl VALUES (31,'Water',NULL,'mm','1'), (32,'Water',31,'','2');

CREATE TABLE legacy_mirror.yw_d_devicemodel_tbl (
    id bigint PRIMARY KEY, name text, category text, deviceclass_id bigint, signaltype text, formula text,
    rangemax double precision, rangemin double precision, paramvalue double precision, dataunit text, supplier text,
    state text, orderbit text, memo text, createtime timestamp
);
INSERT INTO legacy_mirror.yw_d_devicemodel_tbl (id, name, category, deviceclass_id, state) VALUES
    (41,'model-with-deleted-state','1',32,'9');

CREATE TABLE legacy_mirror.yw_d_commnication_tbl (
    longitude text, latitude text,
    id bigint PRIMARY KEY, code text, name text, model_id bigint, serialnumber text, codeaddress text, interval text,
    company_id bigint, commstate text, usingstate text, orderbit text, memo text, createtime timestamp
);
INSERT INTO legacy_mirror.yw_d_commnication_tbl (id, code, name, model_id, company_id, commstate, usingstate) VALUES
    (51,'G-1','gateway',41,11,'2','1'), (52,'G-2','excluded gateway',41,99,'2','1');

CREATE TABLE legacy_mirror.yw_d_videorecord_tbl (
    id bigint PRIMARY KEY, name text, model_id bigint, domainip text, signaltype text, username text, password text,
    passnumber text, httpport text, httpsport text, rtspport text, serverport text, plattype text,
    initpassnumber text, company_id bigint, state text, orderbit text, memo text, createtime timestamp
);
INSERT INTO legacy_mirror.yw_d_videorecord_tbl (id, name, model_id, company_id, state, password) VALUES
    (61,'dvr',41,11,'1','fixture-plaintext'), (62,'excluded dvr',41,99,'1',NULL);

CREATE TABLE legacy_mirror.yw_d_sensor_tbl (
    id bigint PRIMARY KEY, code text, name text, model_id bigint, commucation_id bigint, portnum integer,
    correctvalue double precision, block_id bigint, uplimit double precision, downlimit double precision,
    isonline integer, usingstate text, orderbit text, memo text, createtime timestamp
);
INSERT INTO legacy_mirror.yw_d_sensor_tbl (id, code, name, model_id, commucation_id, block_id, usingstate) VALUES
    (71,'S-1','sensor',41,51,21,'1'), (72,'s-1','duplicate sensor',41,51,21,'1'),
    (73,'S-2','deleted sensor',41,51,21,'9');

CREATE TABLE legacy_mirror.yw_d_controller_tbl (
    company_id bigint DEFAULT 11,
    longitude text, latitude text,
    id bigint PRIMARY KEY, code text, name text, model_id bigint, commucation_id bigint, portnum integer,
    traveloperation text, traveltime integer, travecode text, block_id bigint, onoff text, isonline integer,
    usingstate text, orderbit text, memo text, createtime timestamp
);
INSERT INTO legacy_mirror.yw_d_controller_tbl (id, code, name, model_id, commucation_id, block_id, onoff, usingstate,company_id) VALUES
    (81,'V-1','controller',41,51,21,'1','1',11), (82,'v-1','duplicate controller',41,51,21,'0','1',18),
    (80,'V-1','retired',41,51,21,'0','9',11), (83,'V-3','outside',41,51,21,'0','1',99);

CREATE TABLE legacy_mirror.yw_d_camera_tbl (
    longitude text, latitude text,
    id bigint PRIMARY KEY, name text, model_id bigint, videorecord_id bigint, passnumber integer,
    videourl text, block_id bigint, devicenumber text, usingstate text, orderbit integer, memo text, createtime timestamp
);
INSERT INTO legacy_mirror.yw_d_camera_tbl (id, name, model_id, videorecord_id, passnumber, block_id, usingstate) VALUES
    (91,'camera',41,61,1,21,'2'), (92,'unassigned state',41,NULL,2,NULL,NULL);
