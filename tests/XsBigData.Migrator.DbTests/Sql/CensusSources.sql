CREATE TABLE yf_item_category_tbl (
    id bigint PRIMARY KEY, ic_parent_id bigint, icname varchar(80), isleaf varchar(2),
    orderbit varchar(12), state varchar(2), memo text, createtime datetime NOT NULL DEFAULT '2020-01-01 00:00:00'
) ENGINE=InnoDB;
INSERT INTO yf_item_category_tbl (id, ic_parent_id, icname, isleaf, orderbit, state) VALUES
    (11,22,'old-child','1','wrong','1'), (22,NULL,'old-parent','0','0','1');

CREATE TABLE yf_plant_item_tbl (
    id bigint PRIMARY KEY, ic_id bigint, piname varchar(80), piimage text, year varchar(8),
    outputvalue bigint, yield bigint, unit_value text, unit_yield text, orderbit varchar(12),
    state varchar(2), memo text, createtime datetime NOT NULL DEFAULT '2020-01-01 00:00:00'
) ENGINE=InnoDB;
INSERT INTO yf_plant_item_tbl (id, ic_id, piname, year, state) VALUES
    (31,11,'old-plant','2020','1'), (32,999,'missing-category','0','1'), (33,NULL,'no-category','2020','1');

CREATE TABLE yf_geographyinfo_tbl (
    id bigint PRIMARY KEY, geographyid varchar(40), geographyname varchar(80), area bigint,
    cotent text, imageid text, sortid int, state varchar(2), memo text,
    createtime datetime NOT NULL DEFAULT '2020-01-01 00:00:00'
) ENGINE=InnoDB;
INSERT INTO yf_geographyinfo_tbl (id, geographyid, geographyname, area, sortid, state) VALUES
    (10,'G10','old-region',10,0,'1'), (20,'G10','old-district',20,0,'1'), (30,NULL,'no-parent',30,0,'1');

CREATE TABLE yf_businessentity_tbl (
    id bigint PRIMARY KEY, geographyid varchar(40), bename varchar(80), propertyclass text, typeclass text,
    varieties text, area bigint, legalperson text, address text, lat text, lon text, brand text, authentication text,
    level text, farmcode text, awardingbodies text, showtime text, cotent text, imageurl text,
    seedyieldtotal varchar(30), productyieldtotal varchar(30), seedsalenumtotal varchar(30), productsalenumtotal varchar(30),
    seedsalemontotal varchar(30), productsalemontotal varchar(30),
    seedyieldtotalunit varchar(20), productyieldtotalunit varchar(20), seedsalenumtotalunit varchar(20), productsalenumtotalunit varchar(20),
    sortid int, state varchar(2), memo text, createtime datetime NOT NULL DEFAULT '2020-01-01 00:00:00'
) ENGINE=InnoDB;
INSERT INTO yf_businessentity_tbl (id, geographyid, bename, seedyieldtotal, seedyieldtotalunit,
    productyieldtotalunit, seedsalenumtotalunit, sortid, state) VALUES
    (41,'G10','old-entity','12','KG','MISSING','DUP',0,'1'), (42,'404','unknown-region',NULL,NULL,NULL,NULL,0,'1'),
    (43,NULL,'no-region',NULL,NULL,NULL,NULL,0,'1');

CREATE TABLE yf_geography_propertyinfo_tbl (
    id bigint PRIMARY KEY, geographyid varchar(40), propertyclass text, year varchar(8), outputvalue bigint,
    yield bigint, area bigint, sortid varchar(12), state varchar(2), memo text,
    createtime datetime NOT NULL DEFAULT '2020-01-01 00:00:00'
) ENGINE=InnoDB;
INSERT INTO yf_geography_propertyinfo_tbl (id, geographyid, propertyclass, year, outputvalue, yield, area, state) VALUES
    (51,'20','rice','2020',100,20,5,'1'), (52,'G10','rice','bad',100,20,5,'1');

CREATE TABLE yf_industrialarea_tbl (
    id bigint PRIMARY KEY, geographyid varchar(40), propertyclass text, area bigint, sortid int, state varchar(2), memo text,
    createtime datetime NOT NULL DEFAULT '2020-01-01 00:00:00'
) ENGINE=InnoDB;
INSERT INTO yf_industrialarea_tbl (id, geographyid, propertyclass, area, sortid, state) VALUES (61,'G10','rice',8,0,'1');

CREATE TABLE yf_assortmentcensus_tbl (
    id bigint PRIMARY KEY, geographyid varchar(40), plantitem_id varchar(40), propertyclass text, year varchar(8),
    outputvalue bigint, yield bigint, area bigint, sortid varchar(12), state varchar(2), memo text,
    createtime datetime NOT NULL DEFAULT '2020-01-01 00:00:00'
) ENGINE=InnoDB;
INSERT INTO yf_assortmentcensus_tbl (id, geographyid, plantitem_id, propertyclass, year, outputvalue, yield, area, state) VALUES
    (71,'20','PL31','rice','2020',100,20,5,'1'), (72,NULL,'PL999','rice','2020',100,20,5,'1');

CREATE TABLE yf_proportionoperatingland_tbl (
    id bigint PRIMARY KEY, townname text, area bigint, sortid int, state varchar(2), memo text,
    createtime datetime NOT NULL DEFAULT '2020-01-01 00:00:00'
) ENGINE=InnoDB;
INSERT INTO yf_proportionoperatingland_tbl (id, townname, area, sortid, state) VALUES (81,'town',100,0,'1');

CREATE TABLE yf_industrialoutputranking_tbl (
    id bigint PRIMARY KEY, propertyclass text, outputvalue bigint, sortid int, state varchar(2), memo text,
    createtime datetime NOT NULL DEFAULT '2020-01-01 00:00:00'
) ENGINE=InnoDB;
INSERT INTO yf_industrialoutputranking_tbl (id, propertyclass, outputvalue, sortid, state) VALUES (91,'rice',100,0,'1');

CREATE TABLE ys_parameter_tbl (
    id bigint PRIMARY KEY, parameter_class varchar(40), parameter_key varchar(20), parameter_value varchar(80)
) ENGINE=InnoDB;
INSERT INTO ys_parameter_tbl VALUES
    (1,'JYZT-ZYDW','KG','old-kg'), (2,'JYZT-ZYDW','KG','old-kg'),
    (3,'JYZT-ZYDW','DUP','alpha'), (4,'JYZT-ZYDW','DUP','beta'), (5,'other','MISSING','ignored');
