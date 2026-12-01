# OpenSourcePlaces

This repo is for a new GIS data layer hosted by the [Utah Geospatial Resource Center](https://gis.utah.gov/) (UGRC).  More information about the data can be found in this [Blog Post](https://gis.utah.gov/introducing-open-source-places/) and on UGRC's [OpenSourcePlaces data page](https://gis.utah.gov/data/society/open-source-places/).

`OS_Places_ETL_to_SGID_parquet.py` reads Utah OpenStreetMap GeoParquet themes
from [Parquetry](https://parquetry.geomermaids.com/osm/latest/country=US/state=US-UT/)
with DuckDB and writes the source features into a local file geodatabase. The
ETL requires ArcGIS Pro and DuckDB in the active ArcGIS Pro Python environment,
plus network access to Parquetry. It does not use the Overpass API or download
Geofabrik Shapefiles. Named POIs and amenity areas are retained across mapped
categories, and named cemetery/graveyard landuse polygons are included as
centroid candidates.
