# -*- coding: utf-8 -*-
"""
Created on Wed Mar 23 08:12:44 2022
@author: eneemann

Script to download OSM data and ETL into Open Source Places schema for SGID

23 March 2022: first version of code (EMN)
"""

import os
import time

from arcgis.features import GeoAccessor, GeoSeriesAccessor
import arcpy
from arcpy import metadata as md
import duckdb
import numpy as np
import pandas as pd

import credentials


#: Start timer and print start time
start_time = time.time()
readable_start = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime())
print("The script start time is {}".format(readable_start))
today = time.strftime("%Y%m%d")

#: Set up directories
base_dir = credentials.BASE_DIRECTORY
work_dir = os.path.join(base_dir, f'Utah_{today}')
conn = credentials.CONNECTIONS['SOCIETY']
table = 'SGID.SOCIETY.OpenSourcePlaces'
osplaces_path = os.path.join(conn, table)

if os.path.isdir(work_dir) == False:
    os.mkdir(work_dir)
    
today_db_name = "OSM_Places_" + today
today_db = os.path.join(work_dir, today_db_name + ".gdb")
    
#: Parquetry publishes the state partitions as GeoParquet with WKB geometries.
parquetry_state_url = (
    "https://parquetry.geomermaids.com/osm/latest/"
    "country=US/state=US-UT"
)

#: Local source feature classes built from the Parquetry themes.
pois = os.path.join(today_db, "Parquet_POIs")
poi_areas = os.path.join(today_db, "Parquet_POI_Areas")
transport = os.path.join(today_db, "Parquet_Transport")
buildings = os.path.join(today_db, "Parquet_Buildings")

# Set up SGID paths and variables
SGID = credentials.SGID
county_path = os.path.join(SGID, 'SGID.BOUNDARIES.Counties')
city_path = os.path.join(SGID, 'SGID.LOCATION.AddressSystemQuadrants')
zip_path = os.path.join(SGID, 'SGID.BOUNDARIES.ZipCodes')
block_path = os.path.join(SGID, 'SGID.DEMOGRAPHIC.CensusBlocks2020')
addr_path = os.path.join(SGID, 'SGID.LOCATION.AddressPoints')

#: Get SGID layers names from paths
county = county_path.split('.')[-1]
city = city_path.split('.')[-1]
zipcode = zip_path.split('.')[-1]
block = block_path.split('.')[-1]
addr = addr_path.split('.')[-1]

#: SGID fields to use for given layers
county_field = 'NAME'
city_field = 'GRID_NAME'
zip_field = 'ZIP5'
block_field = 'GEOID20'

SGID_files = [county, city, zipcode, block, addr]
SGID_layers = [county_path, city_path, zip_path, block_path, addr_path]

#: Set up names and paths for feature classes
combined_places_name_WGS84 = 'OS_Places'
combined_places_name = 'OS_Places_UTM'
pois_FC_name = 'POIs'
poi_areas_FC_name = 'POI_Areas'
poi_areas_centroid_name = 'POI_Area_centroids'
pofw_FC_name = 'POFW'
pofw_areas_FC_name = 'POFW_Areas'
pofw_areas_centroid_name = 'POFW_Area_centroids'
transport_FC_name = 'Transport'
buildings_FC_name = 'Buildings'
buildings_centroid_name = 'Building_centroids'
ev_chargers_name = 'EV_chargers'

combined_places_WGS84 = os.path.join(today_db, combined_places_name_WGS84)
combined_places = os.path.join(today_db, combined_places_name)
pois_FC = os.path.join(today_db, pois_FC_name)
poi_areas_FC = os.path.join(today_db, poi_areas_FC_name)
poi_areas_centroid = os.path.join(today_db, poi_areas_centroid_name)
pofw_FC = os.path.join(today_db, pofw_FC_name)
pofw_areas_FC = os.path.join(today_db, pofw_areas_FC_name)
pofw_areas_centroid = os.path.join(today_db, pofw_areas_centroid_name)
transport_FC = os.path.join(today_db, transport_FC_name)
buildings_FC = os.path.join(today_db, buildings_FC_name)
buildings_centroid = os.path.join(today_db, buildings_centroid_name)
ev_chargers = os.path.join(today_db, ev_chargers_name)
combined_places_simple = os.path.join(today_db, 'OS_Places_simple')
combined_places_final = os.path.join(today_db, 'OS_Places_final')

temp_files = [
    pois, poi_areas, transport, buildings, ev_chargers,
    'Building_centroids_original', pois_FC, poi_areas_FC, poi_areas_centroid,
    pofw_FC, pofw_areas_FC, pofw_areas_centroid, transport_FC,
    buildings_FC, buildings_centroid,
]

#: Create working geodatabase with today's date
def create_gdb():
    print("Creating file geodatabase ...")
    if arcpy.Exists(today_db) == False:
        arcpy.CreateFileGDB_management(work_dir, today_db_name)
    
    arcpy.env.workspace = today_db
    arcpy.env.qualifiedFieldNames = False


PARQUET_FEATURE_FIELDS = [
    ("osm_id", "TEXT", 30),
    ("code", "LONG", None),
    ("fclass", "TEXT", 80),
    ("name", "TEXT", 255),
    ("amenity", "TEXT", 100),
    ("cuisine", "TEXT", 255),
    ("tourism", "TEXT", 100),
    ("shop", "TEXT", 100),
    ("website", "TEXT", 1000),
    ("phone", "TEXT", 255),
    ("opening_hours", "TEXT", 1000),
    ("addr_housenumber", "TEXT", 100),
    ("addr_street", "TEXT", 255),
    ("addr_city", "TEXT", 100),
    ("addr_postcode", "TEXT", 30),
    ("brand", "TEXT", 255),
]

PARQUET_FEATURE_COLUMNS = [field[0] for field in PARQUET_FEATURE_FIELDS]
PARQUET_POI_FCLASS = """
CASE
    WHEN amenity = 'vending_machine' THEN 'vending_any'
    WHEN shop = 'car' THEN 'car_dealership'
    WHEN healthcare = 'doctor' THEN 'doctors'
    WHEN amenity = 'grave_yard'
        OR COALESCE(NULLIF(landuse, ''), NULLIF(tags['landuse'], ''))
            IN ('cemetery', 'graveyard')
        THEN 'graveyard'
    ELSE COALESCE(
        NULLIF(NULLIF(amenity, 'yes'), ''),
        NULLIF(NULLIF(shop, 'yes'), ''),
        NULLIF(tourism, ''),
        NULLIF(leisure, ''),
        NULLIF(NULLIF(office, 'yes'), ''),
        NULLIF(healthcare, ''),
        NULLIF(tags['historic'], ''), NULLIF(tags['man_made'], ''),
        NULLIF(landuse, ''), NULLIF(tags['landuse'], ''),
        NULLIF(tags['craft'], ''), NULLIF(tags['sport'], ''),
        NULLIF(tags['club'], ''), NULLIF(tags['emergency'], ''),
        NULLIF(tags['natural'], ''), NULLIF(tags['waterway'], ''),
        NULLIF(tags['public_transport'], ''),
        NULLIF(amenity, ''), NULLIF(shop, ''), NULLIF(office, '')
    )
END
"""


def _create_parquet_feature_class(output_fc, geometry_type):
    """Create a WGS84 feature class with fields shared by all OSM sources."""
    if arcpy.Exists(output_fc):
        arcpy.management.Delete(output_fc)

    arcpy.management.CreateFeatureclass(
        os.path.dirname(output_fc),
        os.path.basename(output_fc),
        geometry_type,
        spatial_reference=arcpy.SpatialReference(4326),
    )
    for field_name, field_type, field_length in PARQUET_FEATURE_FIELDS:
        if field_length is None:
            arcpy.management.AddField(output_fc, field_name, field_type)
        else:
            arcpy.management.AddField(
                output_fc,
                field_name,
                field_type,
                field_length=field_length,
            )


def _write_parquet_features(
    connection,
    query,
    output_fc,
    geometry_type,
    point_on_surface=False,
):
    """Stream a DuckDB query into an ArcGIS feature class using GeoParquet WKB."""
    _create_parquet_feature_class(output_fc, geometry_type)
    insert_fields = ["SHAPE@"] + PARQUET_FEATURE_COLUMNS
    result = connection.execute(query)
    inserted_count = 0

    with arcpy.da.InsertCursor(output_fc, insert_fields) as insert_cursor:
        while rows := result.fetchmany(2000):
            for row in rows:
                wkb = row[-1]
                if wkb is None:
                    continue
                geometry = arcpy.FromWKB(
                    bytes(wkb),
                    arcpy.SpatialReference(4326),
                )

                if point_on_surface and geometry.type != "point":
                    if geometry.type == "polygon":
                        point = geometry.labelPoint
                    elif geometry.type == "polyline":
                        point = geometry.centroid
                    else:
                        raise ValueError(
                            f"Cannot convert {geometry.type} to a place point "
                            f"for {row[0]}."
                        )
                    geometry = arcpy.PointGeometry(
                        point,
                        arcpy.SpatialReference(4326),
                    )

                attributes = list(row[:-1])
                attributes[0] = str(attributes[0])
                insert_cursor.insertRow([geometry] + attributes)
                inserted_count += 1

    print(f"Created {inserted_count} features in {os.path.basename(output_fc)}")


def _parquet_feature_query(table_name, fclass_expression, where_clause="TRUE",
                           name_expression="name"):
    """Select the common source fields, with the OSM tags needed downstream."""
    return f"""
        SELECT
            CAST(osm_id AS VARCHAR) AS osm_id,
            NULL::INTEGER AS code,
            CAST({fclass_expression} AS VARCHAR) AS fclass,
            CAST({name_expression} AS VARCHAR) AS name,
            amenity,
            cuisine,
            tourism,
            shop,
            website,
            phone,
            opening_hours,
            addr_housenumber,
            addr_street,
            addr_city,
            addr_postcode,
            brand,
            geometry
        FROM {table_name}
        WHERE {where_clause}
    """


def download_osm():
    """Read the Utah GeoParquet partitions and create local source feature classes."""
    print("Reading Utah OpenStreetMap GeoParquet from Parquetry ...")
    connection = duckdb.connect(database=":memory:")
    parquet_tables = {
        "pois": "pois",
        "poi_areas": "amenities_polygons",
        "landuse_areas": "landuse",
        "buildings": "buildings",
        "aeroways": "aeroways",
        "railways": "railways",
    }

    try:
        for table_name, theme in parquet_tables.items():
            parquet_url = f"{parquetry_state_url}/{theme}.parquet"
            print(f"Reading Parquetry {theme} theme ...")

            if table_name in ("pois", "poi_areas"):
                select = """
                    osm_id, osm_type, amenity, shop, tourism, leisure, office, healthcare,
                    tags['landuse'] AS landuse, name, brand, website, phone,
                    opening_hours, cuisine,
                    tags['addr:housenumber'] AS addr_housenumber,
                    tags['addr:street'] AS addr_street,
                    tags['addr:city'] AS addr_city,
                    tags['addr:postcode'] AS addr_postcode,
                    tags, geometry
                """
                if table_name == "pois":
                    where = "WHERE osm_type = 'node'"
                else:
                    where = "WHERE osm_type IN ('way', 'relation')"
            elif table_name == "landuse_areas":
                select = """
                    osm_id, osm_type, NULL::VARCHAR AS amenity,
                    NULL::VARCHAR AS shop, NULL::VARCHAR AS tourism,
                    NULL::VARCHAR AS leisure, NULL::VARCHAR AS office,
                    NULL::VARCHAR AS healthcare, landuse, name,
                    NULL::VARCHAR AS brand, NULL::VARCHAR AS website,
                    NULL::VARCHAR AS phone, NULL::VARCHAR AS opening_hours,
                    NULL::VARCHAR AS cuisine,
                    tags['addr:housenumber'] AS addr_housenumber,
                    tags['addr:street'] AS addr_street,
                    tags['addr:city'] AS addr_city,
                    tags['addr:postcode'] AS addr_postcode, tags, geometry
                """
                where = (
                    "WHERE lower(trim(landuse)) IN ('cemetery', 'graveyard')"
                )
            elif table_name == "buildings":
                select = """
                    osm_id, NULL::VARCHAR AS amenity, NULL::VARCHAR AS shop,
                    NULL::VARCHAR AS tourism, NULL::VARCHAR AS leisure,
                    NULL::VARCHAR AS office, NULL::VARCHAR AS healthcare,
                    name, NULL::VARCHAR AS brand, NULL::VARCHAR AS website,
                    NULL::VARCHAR AS phone, NULL::VARCHAR AS opening_hours,
                    NULL::VARCHAR AS cuisine, addr_housenumber,
                    addr_street, addr_city, addr_postcode, tags, building,
                    geometry
                """
                where = "WHERE name IS NOT NULL AND trim(name) <> ''"
            elif table_name == "aeroways":
                select = """
                    osm_id, NULL::VARCHAR AS amenity, NULL::VARCHAR AS shop,
                    NULL::VARCHAR AS tourism, NULL::VARCHAR AS leisure,
                    NULL::VARCHAR AS office, NULL::VARCHAR AS healthcare,
                    name, NULL::VARCHAR AS brand, NULL::VARCHAR AS website,
                    NULL::VARCHAR AS phone, NULL::VARCHAR AS opening_hours,
                    NULL::VARCHAR AS cuisine, NULL::VARCHAR AS addr_housenumber,
                    NULL::VARCHAR AS addr_street, NULL::VARCHAR AS addr_city,
                    NULL::VARCHAR AS addr_postcode, tags, aeroway, geometry
                """
                where = (
                    "WHERE aeroway IN ('aerodrome', 'helipad') "
                    "AND name IS NOT NULL AND trim(name) <> ''"
                )
            else:
                select = """
                    osm_id, NULL::VARCHAR AS amenity, NULL::VARCHAR AS shop,
                    NULL::VARCHAR AS tourism, NULL::VARCHAR AS leisure,
                    NULL::VARCHAR AS office, NULL::VARCHAR AS healthcare,
                    name, NULL::VARCHAR AS brand, NULL::VARCHAR AS website,
                    NULL::VARCHAR AS phone, NULL::VARCHAR AS opening_hours,
                    NULL::VARCHAR AS cuisine, NULL::VARCHAR AS addr_housenumber,
                    NULL::VARCHAR AS addr_street, NULL::VARCHAR AS addr_city,
                    NULL::VARCHAR AS addr_postcode, tags, railway, geometry
                """
                where = (
                    "WHERE railway = 'station' "
                    "AND name IS NOT NULL AND trim(name) <> ''"
                )

            connection.execute(
                f"CREATE TEMP TABLE {table_name} AS "
                f"SELECT {select} FROM read_parquet('{parquet_url}') {where}"
            )

        connection.execute("""
            CREATE TEMP TABLE poi_areas_all AS
            SELECT * FROM poi_areas
            UNION ALL
            SELECT * FROM landuse_areas
        """)

        poi_query = _parquet_feature_query(
            "pois", PARQUET_POI_FCLASS, "TRUE"
        )
        _write_parquet_features(
            connection, poi_query, pois, "POINT"
        )

        poi_area_query = _parquet_feature_query(
            "poi_areas_all", PARQUET_POI_FCLASS, "TRUE"
        )
        _write_parquet_features(
            connection, poi_area_query, poi_areas, "POLYGON"
        )

        building_query = _parquet_feature_query(
            "buildings", "building", "TRUE"
        )
        _write_parquet_features(
            connection, building_query, buildings, "POLYGON"
        )

        transport_query = f"""
            SELECT
                CAST(osm_id AS VARCHAR) AS osm_id,
                NULL::INTEGER AS code,
                CAST(
                    CASE
                        WHEN aeroway = 'aerodrome' THEN 'airport'
                        WHEN aeroway = 'helipad' THEN 'helipad'
                        ELSE 'railway_station'
                    END AS VARCHAR
                ) AS fclass,
                name,
                NULL::VARCHAR AS amenity,
                NULL::VARCHAR AS cuisine,
                NULL::VARCHAR AS tourism,
                NULL::VARCHAR AS shop,
                NULL::VARCHAR AS website,
                NULL::VARCHAR AS phone,
                NULL::VARCHAR AS opening_hours,
                NULL::VARCHAR AS addr_housenumber,
                NULL::VARCHAR AS addr_street,
                NULL::VARCHAR AS addr_city,
                NULL::VARCHAR AS addr_postcode,
                NULL::VARCHAR AS brand,
                geometry
            FROM aeroways
            UNION ALL
            SELECT
                CAST(osm_id AS VARCHAR), NULL::INTEGER, 'railway_station',
                name, NULL::VARCHAR, NULL::VARCHAR, NULL::VARCHAR,
                NULL::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, NULL::VARCHAR,
                NULL::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, NULL::VARCHAR,
                NULL::VARCHAR, geometry
            FROM railways
        """
        _write_parquet_features(
            connection, transport_query, transport, "POINT",
            point_on_surface=True,
        )

        ev_query = _parquet_feature_query(
            "pois",
            "'charging_station'",
            "amenity = 'charging_station'",
            "COALESCE(NULLIF(name, ''), NULLIF(brand, ''), 'EV Charger')",
        )
        ev_area_query = _parquet_feature_query(
            "poi_areas_all",
            "'charging_station'",
            "amenity = 'charging_station' AND osm_type = 'way'",
            "COALESCE(NULLIF(name, ''), NULLIF(brand, ''), 'EV Charger')",
        )
        _write_parquet_features(
            connection,
            f"{ev_query} UNION ALL {ev_area_query}",
            ev_chargers,
            "POINT",
            point_on_surface=True,
        )
    finally:
        connection.close()


#: Copy SGID data layers to local for faster processing
#: This seems to be a little faster than hitting the internal SGID for point-in-polygon analyses
def export_sgid():
    export_time = time.time()
    for item in SGID_layers:
        exported = item.rsplit('.', 1)[-1]
        if arcpy.Exists(os.path.join(today_db, exported)):
            arcpy.management.Delete(os.path.join(today_db, exported))
        print(f"Exporting SGID {item} to: {exported}")
        arcpy.FeatureClassToFeatureClass_conversion (item, today_db, exported)     
    
    print("Time elapsed exporting SGID data: {:.2f}s".format(time.time() - export_time))


#: Create intial set of point features from   
def create_places():
    #: Keep every named, categorized POI. The source theme already narrows these
    #: records to POI features, so a fixed fclass allowlist would drop newly
    #: introduced categories such as fuel, parking, and many shop types.
    poi_query = (
        "name IS NOT NULL AND name NOT IN ('', ' ') "
        "AND fclass IS NOT NULL AND fclass <> '' "
        "AND fclass NOT IN "
        "('camp_pitch', 'place_of_worship', 'charging_station')"
    )
        
    arcpy.conversion.FeatureClassToFeatureClass(pois, today_db, pois_FC_name, poi_query)
    arcpy.conversion.FeatureClassToFeatureClass(pois_FC, today_db, combined_places_name_WGS84)
    print(f"Combined_places is starting with {arcpy.management.GetCount(combined_places_WGS84)[0]} features from POIs")
    
    #: Project combined_places_WGS84 into UTM 12N (26912)
    print(f"Projecting {combined_places_WGS84} to UTM 12N ...")
    sr = arcpy.SpatialReference(26912)
    arcpy.management.Project(combined_places_WGS84, combined_places, sr)
    
    #: Keep all named, categorized areas, including the newly loaded cemetery
    #: landuse polygons. Preserve the existing exclusion of individual golf holes.
    poi_areas_query = (
        "name IS NOT NULL AND name NOT IN ('', ' ') "
        "AND fclass IS NOT NULL AND fclass <> '' "
        "AND fclass NOT IN "
        "('camp_pitch', 'place_of_worship', 'charging_station') "
        "AND (fclass <> 'golf_course' OR "
        "(name NOT LIKE '%Hole%' AND name NOT LIKE '%hole%'))"
    )
    
    arcpy.conversion.FeatureClassToFeatureClass(poi_areas, today_db, poi_areas_FC_name, poi_areas_query)
    arcpy.management.MakeFeatureLayer(poi_areas_FC, "poi_areas_lyr")
    
    #: Select those that aren't within 3m of existing OS places
    arcpy.management.SelectLayerByLocation("poi_areas_lyr", "INTERSECT", combined_places, "3 Meters", "NEW_SELECTION", "INVERT")
    arcpy.management.FeatureToPoint("poi_areas_lyr", poi_areas_centroid, "INSIDE")
    
    #: Append queried POI_Areas into OS_Places
    print(f"Adding {arcpy.management.GetCount(poi_areas_centroid)[0]} POI area features to combined_places")
    arcpy.management.Append(poi_areas_centroid, combined_places, "NO_TEST")


def add_ev_chargers():
    """Append charging stations prepared directly from the Parquetry themes."""
    print(f"Adding {arcpy.management.GetCount(ev_chargers)[0]} EV Chargers to combined_places")
    arcpy.management.Append(ev_chargers, combined_places, "NO_TEST")


def add_pofw():
    #: Add queried POFW into Geodatabase
    pofw_query = "amenity = 'place_of_worship' AND name NOT IN ('', ' ')"
    arcpy.conversion.FeatureClassToFeatureClass(pois, today_db, pofw_FC_name, pofw_query)
    print(f"Adding {arcpy.management.GetCount(pofw_FC)[0]} POFW features to combined_places")
    arcpy.management.Append(pofw_FC, combined_places, "NO_TEST")


def add_pofw_areas():
    #: Add queried POFW_Areas into Geodatabase
    pofw_areas_query = "amenity = 'place_of_worship' AND name NOT IN ('', ' ')"
    arcpy.conversion.FeatureClassToFeatureClass(poi_areas, today_db, pofw_areas_FC_name, pofw_areas_query)
    arcpy.management.MakeFeatureLayer(pofw_areas_FC, "pofw_areas_lyr")
    
    #: Select those that aren't within 3m of existing POFW points
    arcpy.management.SelectLayerByLocation("pofw_areas_lyr", "INTERSECT", pofw_FC, "3 Meters", "NEW_SELECTION", "INVERT")
    #: Convert polygons to internal centroids
    arcpy.management.FeatureToPoint("pofw_areas_lyr", pofw_areas_centroid, "INSIDE")
    print(f"Adding {arcpy.management.GetCount(pofw_areas_centroid)[0]} POFW area features to combined_places")
    arcpy.management.Append(pofw_areas_centroid, combined_places, "NO_TEST")


def add_transportation():
    #: Add queried Transportation locations into Geodatabase
    transport_query = "fclass IN ('airport', 'helipad', 'railway_station') and name NOT IN ('', ' ')"
    arcpy.conversion.FeatureClassToFeatureClass(transport, today_db, transport_FC_name, transport_query)
    arcpy.management.MakeFeatureLayer(transport_FC, "transport_lyr")
    #: Select those that aren't within 10m of existing OS places
    arcpy.management.SelectLayerByLocation("transport_lyr", "INTERSECT", combined_places, "10 Meters", "NEW_SELECTION", "INVERT")
    print(f"Adding {arcpy.management.GetCount('transport_lyr')[0]} transportation features to combined_places")
    arcpy.management.Append("transport_lyr", combined_places, "NO_TEST")


def numeric_check(string):
    #: Function to check for short names or names dominated by numeric characters (1234, 750A, etc.)
    stripped = string.strip().casefold().replace('building', '')
    numeric = 0
    total = len(stripped)
    
    for char in stripped:
        if char.isnumeric() or char in ('-'):
            numeric += 1
            
    percent = float(numeric / total) if total else 0
    
    if total < 3:
        result = 'bad'
    elif percent > 0.5:
        result = 'bad'
    else:
        result = 'good'
        
    return result


def add_buildings():
    #: Add queried Buildings into Geodatabase
    buildings_query = "name NOT IN ('', ' ')"
    arcpy.conversion.FeatureClassToFeatureClass(buildings, today_db, buildings_FC_name, buildings_query)
    arcpy.management.MakeFeatureLayer(buildings_FC, "buildings_lyr")
    
    #: Not using SelectByLocation, will use all buildings and filter duplicates later based on spatial index
    #: Convert polygons to internal centroids
    arcpy.management.FeatureToPoint("buildings_lyr", buildings_centroid, "INSIDE")
    arcpy.management.AddField(buildings_centroid, "Numeric", "TEXT", "", "", 10)
    arcpy.management.CopyFeatures(buildings_centroid, os.path.join(today_db, 'Building_centroids_original'))
    
    #: Filter out buildings with bad/numeric names (like '12C', 'Building 15', just a house number, etc.)
    good_count = 0
    bad_count = 0
    fields = ['name', 'Numeric']
    with arcpy.da.UpdateCursor(buildings_centroid, fields) as update_cursor:
        print("Looping through rows in FC to check for bad building names ...")
        for row in update_cursor:
            check = numeric_check(row[0])
            row[1] = check
            if check == 'good':
                good_count += 1
                update_cursor.updateRow(row)
            else:
                bad_count += 1
                update_cursor.deleteRow()
                
    print(f'Count of good building names found: {good_count}')
    print(f'Count of bad building names found: {bad_count}')
    print(f"Adding {arcpy.management.GetCount(buildings_centroid)[0]} building features to combined_places")
    arcpy.management.Append(buildings_centroid, combined_places, "NO_TEST")


def assign_poly_attr(pts, polygonDict):
    #: Assing polygon attributes to poins using near tables to get the nearsest polygon info
    arcpy.env.workspace = os.path.dirname(pts)
    arcpy.env.overwriteOutput = True
    
    for lyr in polygonDict:
        #: Set path to polygon layer
        polyFC = polygonDict[lyr]['poly_path']
        print (polyFC)
        
        #: Generate near table for each polygon layer
        neartable = 'in_memory\\near_table'
        arcpy.analysis.GenerateNearTable(pts, polyFC, neartable, '1 Meters', 'NO_LOCATION', 'NO_ANGLE', 'CLOSEST')
        
        #: Create dictionaries to store data
        pt_poly_link = {}       #: Dictionary to link points and polygons by OIDs 
        poly_OID_field = {}     #: Dictionary to store polygon NEAR_FID as key, polygon field as value
    
        #: Loop through near table, store point IN_FID (key) and polygon NEAR_FID (value) in dictionary (links two features)
        with arcpy.da.SearchCursor(neartable, ['IN_FID', 'NEAR_FID', 'NEAR_DIST']) as nearCur:
            for row in nearCur:
                pt_poly_link[row[0]] = row[1]       # IN_FID will return NEAR_FID
                #: Add all polygon OIDs as key in dictionary
                poly_OID_field.setdefault(row[1])
        
        #: Loop through polygon layer, if NEAR_FID key in poly_OID_field, set value to poly field name
        with arcpy.da.SearchCursor(polyFC, ['OID@', polygonDict[lyr]['poly_field']]) as polyCur:
            for row in polyCur:
                if row[0] in poly_OID_field:
                    poly_OID_field[row[0]] = row[1]
        
        #: Loop through points layer, using only OID and field to be updated
        with arcpy.da.UpdateCursor(pts, ['OID@', lyr]) as uCur:
            for urow in uCur:
                try:
                    #: Search for corresponding polygon OID in polygon dictionay (polyDict)
                    if pt_poly_link[urow[0]] in poly_OID_field:
                        #: If found, set point field equal to polygon field
                        #: IN_FID in pt_poly_link returns NEAR_FID, which is key in poly_OID_field that returns value of polygon field
                        urow[1] =  poly_OID_field[pt_poly_link[urow[0]]]
                except:         #: If error raised, just put a blank in the field
                    urow[1] = ''
                uCur.updateRow(urow)
    
        #: Delete in memory near table
        arcpy.management.Delete(neartable)

#: Add polygon attributes (county, city, zip, block_id)
def add_attributes():
    #: Delete features that are not in Utah
    if arcpy.Exists("places_outside_utah"):
        arcpy.management.Delete("places_outside_utah")
    arcpy.management.MakeFeatureLayer(combined_places, "places_outside_utah")
    arcpy.management.SelectLayerByLocation("places_outside_utah", "INTERSECT", county_path, "10 Meters", "NEW_SELECTION", "INVERT")
    arcpy.management.DeleteFeatures("places_outside_utah")
    
    #: Running into issues with CensusBlocks, so exporting to shapefile
    census_blocks_shp = os.path.join(work_dir, 'census_blocks.shp')
    if not arcpy.Exists(census_blocks_shp):
        print("Exporting CensusBlocks2020 to shapefile ...")
        arcpy.FeatureClassToFeatureClass_conversion (block_path, work_dir, 'census_blocks.shp')   
    
    #: Add fields to feature class
    print("Adding new fields to combined_places")
    arcpy.management.AddField(combined_places, "county", "TEXT", "", "", 25, field_alias="County")
    arcpy.management.AddField(combined_places, "city", "TEXT", "", "", 50, field_alias="City")
    arcpy.management.AddField(combined_places, "zip", "TEXT", "", "", 5, field_alias="Zip Code")
    arcpy.management.AddField(combined_places, "block_id", "TEXT", "", "", 15, field_alias="Census Block ID")
    
    #: Set up path and field of interest for each polygon layer
    poly_dict = {
            'county': {'poly_path': county, 'poly_field': county_field},
            'city': {'poly_path': city, 'poly_field': city_field},
            'zip': {'poly_path': zipcode, 'poly_field': zip_field},
            'block_id': {'poly_path': census_blocks_shp, 'poly_field': block_field}
            }
    
    print("Populating new fields from polygons")
    poly_time = time.time()
    assign_poly_attr(combined_places, poly_dict)
    print("Time elapsed populating polygon attributes: {:.2f}s".format(time.time() - poly_time))


def remove_duplicates():
    #: De-duplicate final data based on concatening name and block_id as a pseudo spatial index
    duplicate_time = time.time()
    #: First, identify duplicates
    duplicate_oids = []
    string_dict = {}
    dup_fields = ['name', 'block_id', 'OID@']
    with arcpy.da.SearchCursor(combined_places, dup_fields) as search_cursor:
        print("Looping through rows in FC to check for duplicates within a census block ...")
        for row in search_cursor:
            string_code = row[0] + ' ' + row[1]
            if string_code.casefold() in string_dict:
                duplicate_oids.append(row[2])
            
            string_dict.setdefault(string_code.casefold())
    
    #: Second, remove duplicates
    print(f'Removing {len(duplicate_oids)} duplicates ...')
    duplicate_query = f"""OBJECTID IN ({", ".join([str(oid) for oid in duplicate_oids])}) OR county IN ('', ' ')"""
    with arcpy.da.UpdateCursor(combined_places, ['OID@'], duplicate_query) as update_cursor:
        print("Looping through rows in FC to delete duplicates ...")
        for row in update_cursor:
            update_cursor.deleteRow()
                
    print("Time elapsed finding and deleting duplicates: {:.2f}s".format(time.time() - duplicate_time))


def add_addresses():
    #: Add ugrc_addr field from address points within 25m
    address_time = time.time()  
    
    #: Field Map FullAdd into the new address field
    fms = arcpy.FieldMappings()
    #: Add all fields from the original combined_places
    fms.addTable(combined_places)
    fms.addTable(addr)
        
    #: Remove unwanted fields from the join list
    keep_fields = [
        'osm_id', 'code', 'fclass', 'name', 'county', 'city', 'zip', 'block_id',
        'FullAdd', 'amenity', 'cuisine', 'tourism', 'shop', 'website', 'phone',
        'opening_hours', 'addr_housenumber', 'addr_street', 'addr_city',
        'addr_postcode', 'brand',
    ]
    for field in fms.fields:
        if field.name not in keep_fields:
            fms.removeFieldMap(fms.findFieldMapIndex(field.name))
    
    #: Complete spatial join with field mapping
    arcpy.analysis.SpatialJoin(combined_places, addr, combined_places_simple, 'JOIN_ONE_TO_ONE', 'KEEP_ALL', fms, 'CLOSEST', '25 Meters', 'addr_dist')
    print("Time elapsed joining near addresses: {:.2f}s".format(time.time() - address_time))


def calc_fields():
    #: Clean up schema and calculate fields
    #: Delete unneeded/unwanted fields
    arcpy.management.DeleteField(combined_places_simple, ['Join_Count', 'TARGET_FID', ])
    
    #: Rename FullAdd field to ugrc_addr
    arcpy.management.AlterField(combined_places_simple, 'FullAdd', 'ugrc_addr', 'ugrc_addr')
    
    #: Add disclaimer field
    arcpy.management.AddField(combined_places_simple, "disclaimer", "TEXT", "", "", 150, field_alias="Disclaimer")
    
    #: Calculate fields (disclaimer, replace blanks with NULLs)
    calc_time = time.time()
    #                   0            1             2         3       4   
    calc_fields = ['ugrc_addr', 'addr_dist', 'disclaimer', 'city', 'zip']
    with arcpy.da.UpdateCursor(combined_places_simple, calc_fields) as update_cursor:
        print("Looping through rows in FC to calculate fields ...")
        for row in update_cursor:
            if row[0] is None:
                row[1] = None
            else:
                row[2] = 'ugrc_addr is NOT official, it is based on the nearest address point (within 25m) in UGRC database, addr_dist provides distance from actual point'
            if row[3] in ('', ' '):
                row[3] = None
            if row[4] in ('', ' '):
                row[4] = None
                
            update_cursor.updateRow(row)
    
    #: Add fields for lon/lat values
    arcpy.management.AddField(combined_places_simple, 'lon', 'FLOAT', field_scale="6", field_alias="Longitude")
    arcpy.management.AddField(combined_places_simple, 'lat', 'FLOAT', field_scale="6", field_alias="Latitude")

    #: Calculate lon/lat values for all points (in WGS84 coords)
    lat_calc = 'arcpy.PointGeometry(!Shape!.centroid, !Shape!.spatialReference).projectAs(arcpy.SpatialReference(4326)).centroid.Y'
    lon_calc = 'arcpy.PointGeometry(!Shape!.centroid, !Shape!.spatialReference).projectAs(arcpy.SpatialReference(4326)).centroid.X'

    arcpy.management.CalculateField(combined_places_simple, 'lat', lat_calc, "PYTHON3")
    arcpy.management.CalculateField(combined_places_simple, 'lon', lon_calc, "PYTHON3")

    print("Time elapsed calculating fields: {:.2f}s".format(time.time() - calc_time))


def final_numeric_check():
    arcpy.management.AddField(combined_places_simple, "NUM_CHECK", "TEXT", "", "", 10)
    
    #: Filter out place names with bad/numeric names (like '12C', 'Building 15', just a house number, etc.)
    good_count = 0
    bad_count = 0
    fields = ['name', 'NUM_CHECK']
    with arcpy.da.UpdateCursor(combined_places_simple, fields) as update_cursor:
        print("Looping through rows in FC to check for numeric place names ...")
        for row in update_cursor:
            check = numeric_check(row[0])
            row[1] = check
            if check == 'good':
                good_count += 1
                update_cursor.updateRow(row)
            else:
                bad_count += 1
                update_cursor.deleteRow()
                
    print(f'Count of good place names found: {good_count}')
    print(f'Count of bad (numeric) place names found: {bad_count}')
    
    arcpy.management.DeleteField(combined_places_simple, ['NUM_CHECK'])


def delete_files():
    #: Delete temporary and intermediate files
    print("Deleting copied SGID files ...")
    for file in SGID_files:
        if arcpy.Exists(file):
            print(f"Deleting {file} ...")
            arcpy.management.Delete(file)
    
    print("Deleting temporary files ...")
    for file in temp_files:
        if arcpy.Exists(file):
            print(f"Deleting {file} ...")
            arcpy.management.Delete(file)
    
    print("Deleting OSM shapefiles ...")
    arcpy.env.workspace = work_dir  
    featureclasses = arcpy.ListFeatureClasses('*.shp')
    for fc in featureclasses:
        print(f"Deleting {fc} ...")
        arcpy.management.Delete(fc)
        
#: Build the OSM address from tags already carried with each Parquet feature.
def calc_address(row):
    address_fields = [
        'addr_housenumber',
        'addr_street',
        'addr_city',
        'addr_postcode',
    ]
    address_parts = [
        str(row[field]).strip()
        for field in address_fields
        if pd.notna(row[field]) and str(row[field]).strip()
    ]
    row['OSM_addr'] = ' '.join(address_parts)
    
    return row


def add_parquet_fields():
    """Finalize OSM attributes already loaded alongside each Parquet feature."""
    parquet_start_time = time.time()
    print("Preparing Parquet attributes for the final feature class ...")
    places_sdf = pd.DataFrame.spatial.from_featureclass(combined_places_simple)

    print("Calculating OSM addresses from feature attributes ...")
    places_sdf = places_sdf.apply(calc_address, axis=1)

    yes_categories = (
        places_sdf['fclass'].astype('string').str.strip().str.casefold() == 'yes'
    )
    places_sdf.loc[yes_categories, 'fclass'] = 'building'

    #: Remove staging fields that were only needed to carry source tags.
    places_sdf.drop([
        'code', 'brand', 'addr_housenumber', 'addr_street',
        'addr_city', 'addr_postcode',
    ], axis=1, inplace=True)
    places_sdf['OSM_addr'].replace(r'^\s*$', np.nan, regex=True, inplace=True)
    places_sdf.rename(columns={'fclass': 'category', 'opening_hours': 'open_hours'}, inplace=True)
    
    #: Export the final spatial dataframe to a feature class
    places_sdf.spatial.to_featureclass(location=combined_places_final)

    print("Time elapsed preparing Parquet fields: {:.2f}s".format(time.time() - parquet_start_time))


def update_sgid():   
    #: Report change in feature count
    sgid_count = arcpy.management.GetCount(osplaces_path)[0]
    new_count = arcpy.management.GetCount(combined_places_final)[0]
    new_rows = int(new_count) - int(sgid_count)
    print(f"Current SGID OpenSourcePlaces row count: {sgid_count}")
    print(f"New OpenSourcePlaces row count: {new_count}")
    print(f"Number of new features: {new_rows}")
    
    #: Truncate current table
    print(f"Truncating SGID table: ({table}) ...")
    arcpy.management.TruncateTable(osplaces_path)
    
    #: Load data into current table
    print("Loading new features into SGID ...")
    arcpy.management.Append(combined_places_final, osplaces_path, "NO_TEST")


def update_metadata():
    #: Get current date in correct format
    date_meta = time.strftime("%B %d, %Y")
    print(f"Updating SGID metadata for today's date: {date_meta} ...")
    
    #: Rebuild metadata.description string with new date
    metadata = md.Metadata(osplaces_path)
    start = metadata.description.split('Last update:', 1)[0]
    end = metadata.description.split(r'</SPAN>', 1)[1]
    new_description = ''.join([start, 'Last update: ', date_meta, r'</SPAN>', end])

    metadata.description = new_description
    metadata.save()


#: Call functions 
create_gdb()
download_osm()
export_sgid()
create_places()
add_ev_chargers()
add_pofw()
add_pofw_areas()
add_transportation()
add_buildings()
add_attributes()
remove_duplicates()
add_addresses()
calc_fields()
final_numeric_check()
print("Time elapsed before Parquet attribute preparation: {:.2f}s".format(time.time() - start_time))
add_parquet_fields()
delete_files()
update_sgid()
update_metadata()


#: Stop timer and print end time
print("Script shutting down ...")
readable_end = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime())
print("The script end time is {}".format(readable_end))
print("Time elapsed: {:.2f}s".format(time.time() - start_time))
