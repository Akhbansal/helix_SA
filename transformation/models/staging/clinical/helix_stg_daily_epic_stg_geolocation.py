from geopy.geocoders import Nominatim
import pandas as pd
from snowflake.snowpark.functions import concat, lit
import time

def model(dbt, session):
    dbt.config(materialized="table",packages = ["geopy","pandas"], alias = "GEOLOCATION")
    
    geolocator = Nominatim(user_agent="my_geocoder")

    # Read addresses from Snowflake table
    df = session.table("HELIX_DB_STG_DEV.STG_CLINICAL.STG_CLARITY_PATIENT").select("ADD_LINE_1","ADD_LINE_2","CITY","ZIP",concat("ADD_LINE_1", lit(", "), "ADD_LINE_2",lit(", "),"CITY",lit(", "),"ZIP").alias("FULL_ADDRESS"))
    pandas_df = df.to_pandas()

    latitude_list = []
    longitude_list = []
    full_address_list = pandas_df["FULL_ADDRESS"]
    for i in full_address_list:
        location = geolocator.geocode(i, timeout=10)
        latitude_list.append(location.latitude)
        longitude_list.append(location.longitude)
        time.sleep(10)  

    print(latitude_list)
    print(longitude_list)

    pandas_df['LATITUDE'] =  latitude_list
    pandas_df['LONGITUDE'] = longitude_list

    # Return as Snowpark DataFrame
    return session.create_dataframe(pandas_df)
