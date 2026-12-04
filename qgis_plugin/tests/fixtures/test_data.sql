-- Sample Victorian-style data for the plugin integration tests.
--
-- Everything is in EPSG:7899 with small planar coordinates so the expected
-- intersections can be worked out by hand.
--
--   parcel 1: (0,0)-(400,200)      parcel 2: (400,0)-(600,200)
--   EVC 11:   (0,0)-(300,200)      EVC 22:   (300,0)-(600,200)
--   GipP:     (0,0)-(250,200)      VVP:      (250,0)-(600,200)

CREATE EXTENSION IF NOT EXISTS postgis;

DROP TABLE IF EXISTS parcel_property, parcel_detail, property_detail,
    parcel_view, nv1750_evc, bioregions CASCADE;

CREATE TABLE parcel_view (
    pfi bigint PRIMARY KEY,
    geom geometry(MultiPolygon, 7899)
);
CREATE TABLE nv1750_evc (
    evc integer,
    x_evcname text,
    geom geometry(MultiPolygon, 7899)
);
CREATE TABLE bioregions (
    bioregcode text,
    bioregion text,
    geom geometry(MultiPolygon, 7899)
);
CREATE TABLE parcel_property (
    pr_pfi bigint,
    parcel_pfi bigint
);
CREATE TABLE parcel_detail (
    pfi bigint,
    view_pfi bigint
);
CREATE TABLE property_detail (
    pfi bigint,
    view_pfi bigint
);

INSERT INTO parcel_view (pfi, geom) VALUES
    (1, ST_Multi(ST_MakeEnvelope(0, 0, 400, 200, 7899))),
    (2, ST_Multi(ST_MakeEnvelope(400, 0, 600, 200, 7899)));

INSERT INTO nv1750_evc (evc, x_evcname, geom) VALUES
    (11, 'EVC 11', ST_Multi(ST_MakeEnvelope(0, 0, 300, 200, 7899))),
    (22, 'EVC 22', ST_Multi(ST_MakeEnvelope(300, 0, 600, 200, 7899)));

INSERT INTO bioregions (bioregcode, bioregion, geom) VALUES
    ('GipP', 'Gippsland Plain', ST_Multi(ST_MakeEnvelope(0, 0, 250, 200, 7899))),
    ('VVP', 'Victorian Volcanic Plain', ST_Multi(ST_MakeEnvelope(250, 0, 600, 200, 7899)));

-- Property 500 owns parcel 1; property 501 owns parcel 2.
INSERT INTO property_detail (pfi, view_pfi) VALUES (100, 500), (101, 501);
INSERT INTO parcel_property (pr_pfi, parcel_pfi) VALUES (100, 1), (101, 2);
INSERT INTO parcel_detail (pfi, view_pfi) VALUES (1, 1), (2, 2);

-- The same data under different table names, as a newer database might have.
-- Views keep the contents identical so results can be compared directly.
CREATE SCHEMA IF NOT EXISTS v2;
CREATE OR REPLACE VIEW v2.parcels AS SELECT * FROM public.parcel_view;
CREATE OR REPLACE VIEW v2.evc AS SELECT * FROM public.nv1750_evc;
CREATE OR REPLACE VIEW v2.bioregion AS SELECT * FROM public.bioregions;
CREATE OR REPLACE VIEW v2.parcel_property_link AS SELECT * FROM public.parcel_property;
CREATE OR REPLACE VIEW v2.parcel_detail_v2 AS SELECT * FROM public.parcel_detail;
CREATE OR REPLACE VIEW v2.property_detail_v2 AS SELECT * FROM public.property_detail;

-- A case sensitive name, which only resolves when it is quoted.
CREATE OR REPLACE VIEW v2."ParcelView" AS SELECT * FROM public.parcel_view;

-- Different column names as well, and without the columns the plugin does not
-- need (the EVC name and the bioregion name).
CREATE SCHEMA IF NOT EXISTS v3;
CREATE OR REPLACE VIEW v3.parcels AS
    SELECT pfi AS parcel_pfi, geom AS geometry FROM public.parcel_view;
CREATE OR REPLACE VIEW v3.evc AS
    SELECT evc AS evc_code, geom AS geometry FROM public.nv1750_evc;
CREATE OR REPLACE VIEW v3.bioregion AS
    SELECT bioregcode AS code, geom AS geometry FROM public.bioregions;
CREATE OR REPLACE VIEW v3.parcel_property_link AS
    SELECT pr_pfi AS property_pfi, parcel_pfi FROM public.parcel_property;
CREATE OR REPLACE VIEW v3.parcel_detail_v2 AS
    SELECT pfi AS parcel_pfi, view_pfi AS parcel_view_pfi FROM public.parcel_detail;
CREATE OR REPLACE VIEW v3.property_detail_v2 AS
    SELECT pfi AS property_pfi, view_pfi AS property_view_pfi FROM public.property_detail;

-- A mixed case column name.
CREATE OR REPLACE VIEW v3."BioregionMixed" AS
    SELECT bioregcode AS "BioRegCode", geom FROM public.bioregions;
