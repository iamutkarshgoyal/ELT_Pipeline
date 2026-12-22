import openmeteo_requests

import os
from dotenv import load_dotenv
import pandas as pd
import requests_cache
from retry_requests import retry

from snowflake.snowpark import Session

load_dotenv()


def _connect_to_snowflake():
    """Connect to Snowflake using Snowpark."""
    connection_parameters = {
        "account": os.getenv("SNOWFLAKE_ACCOUNT"),
        "user": os.getenv("SNOWFLAKE_USER"),
        "password": os.getenv("SNOWFLAKE_PASSWORD"),
        "role": os.getenv("SNOWFLAKE_ROLE"),
        "warehouse": os.getenv("SNOWFLAKE_WAREHOUSE"),
        "database": os.getenv("SNOWFLAKE_DATABASE"),
        "schema": os.getenv("SNOWFLAKE_SCHEMA"),
    }
    return Session.builder.configs(connection_parameters).create()


snowflake_connection = _connect_to_snowflake()


# Setup the Open-Meteo API client with cache and retry on error
cache_session = requests_cache.CachedSession('.cache', expire_after = 3600)
retry_session = retry(cache_session, retries = 5, backoff_factor = 0.2)
openmeteo = openmeteo_requests.Client(session = retry_session)

# Make sure all required weather variables are listed here
# The order of variables in hourly or daily is important to assign them correctly below
url = os.getenv("url")

params = {
	"latitude": [19.0728, 28.6519, 12.9719, 13.0878, 26.8393],
	"longitude": [72.8826, 77.2315, 77.5937, 80.2785, 80.9231],
	"daily": ["weather_code", "moon_phase", "moonset", "moonrise", "sunshine_duration", "daylight_duration", "sunset", "sunrise", "rain_sum", "showers_sum", "snowfall_sum", "precipitation_sum", "precipitation_hours", "precipitation_probability_max", "et0_fao_evapotranspiration", "shortwave_radiation_sum", "wind_direction_10m_dominant", "wind_gusts_10m_max", "wind_speed_10m_max", "uv_index_clear_sky_max", "uv_index_max", "apparent_temperature_max", "temperature_2m_min", "temperature_2m_max", "apparent_temperature_min"],
	"hourly": ["temperature_2m", "relative_humidity_2m", "dew_point_2m", "rain", "weather_code", "pressure_msl", "visibility", "wind_speed_10m"],
	"current": ["temperature_2m", "relative_humidity_2m", "is_day", "wind_speed_10m", "snowfall", "rain", "weather_code", "pressure_msl"],
	"past_days": 14,
}
responses = openmeteo.weather_api(url, params = params)

# Days without a moonrise or moonset return this value instead of a timestamp
missing_int64 = 9223372036854775807

# Process 5 locations
for response in responses:
	print(f"\nCoordinates: {abs(response.Latitude())}°{'S' if response.Latitude() < 0 else 'N'} {abs(response.Longitude())}°{'W' if response.Longitude() < 0 else 'E'}")
	print(f"Elevation: {response.Elevation()} m asl")
	print(f"Timezone difference to GMT+0: {response.UtcOffsetSeconds()}s")
	
	# Process current data. The order of variables needs to be the same as requested.
	current = response.Current()
	current_temperature_2m = current.Variables(0).Value()
	current_relative_humidity_2m = current.Variables(1).Value()
	current_is_day = current.Variables(2).Value()
	current_wind_speed_10m = current.Variables(3).Value()
	current_snowfall = current.Variables(4).Value()
	current_rain = current.Variables(5).Value()
	current_weather_code = current.Variables(6).Value()
	current_pressure_msl = current.Variables(7).Value()
	
	print(f"\nCurrent time: {current.Time()}")
	print(f"Current temperature_2m: {current_temperature_2m}")
	print(f"Current relative_humidity_2m: {current_relative_humidity_2m}")
	print(f"Current is_day: {current_is_day}")
	print(f"Current wind_speed_10m: {current_wind_speed_10m}")
	print(f"Current snowfall: {current_snowfall}")
	print(f"Current rain: {current_rain}")
	print(f"Current weather_code: {current_weather_code}")
	print(f"Current pressure_msl: {current_pressure_msl}")
	
	# Process hourly data. The order of variables needs to be the same as requested.
	hourly = response.Hourly()
	hourly_temperature_2m = hourly.Variables(0).ValuesAsNumpy()
	hourly_relative_humidity_2m = hourly.Variables(1).ValuesAsNumpy()
	hourly_dew_point_2m = hourly.Variables(2).ValuesAsNumpy()
	hourly_rain = hourly.Variables(3).ValuesAsNumpy()
	hourly_weather_code = hourly.Variables(4).ValuesAsNumpy()
	hourly_pressure_msl = hourly.Variables(5).ValuesAsNumpy()
	hourly_visibility = hourly.Variables(6).ValuesAsNumpy()
	hourly_wind_speed_10m = hourly.Variables(7).ValuesAsNumpy()
	
	hourly_data = {
		"date": pd.date_range(
			start = pd.to_datetime(hourly.Time(), unit = "s", utc = True),
			end =  pd.to_datetime(hourly.TimeEnd(), unit = "s", utc = True),
			freq = pd.Timedelta(seconds = hourly.Interval()),
			inclusive = "left"
		)
	}
	
	hourly_data["temperature_2m"] = hourly_temperature_2m
	hourly_data["relative_humidity_2m"] = hourly_relative_humidity_2m
	hourly_data["dew_point_2m"] = hourly_dew_point_2m
	hourly_data["rain"] = hourly_rain
	hourly_data["weather_code"] = hourly_weather_code
	hourly_data["pressure_msl"] = hourly_pressure_msl
	hourly_data["visibility"] = hourly_visibility
	hourly_data["wind_speed_10m"] = hourly_wind_speed_10m
	
	hourly_dataframe = pd.DataFrame(data = hourly_data)
	print("\nHourly data\n", hourly_dataframe)
	
	# Process daily data. The order of variables needs to be the same as requested.
	daily = response.Daily()
	daily_weather_code = daily.Variables(0).ValuesAsNumpy()
	daily_moonset = daily.Variables(2).ValuesInt64AsNumpy()
	daily_moonrise = daily.Variables(3).ValuesInt64AsNumpy()
	daily_sunshine_duration = daily.Variables(4).ValuesAsNumpy()
	daily_daylight_duration = daily.Variables(5).ValuesAsNumpy()
	daily_sunset = daily.Variables(6).ValuesInt64AsNumpy()
	daily_sunrise = daily.Variables(7).ValuesInt64AsNumpy()
	daily_temperature_2m_min = daily.Variables(22).ValuesAsNumpy()
	daily_temperature_2m_max = daily.Variables(23).ValuesAsNumpy()
	
	daily_data = {
		"date": pd.date_range(
			start = pd.to_datetime(daily.Time(), unit = "s", utc = True),
			end =  pd.to_datetime(daily.TimeEnd(), unit = "s", utc = True),
			freq = pd.Timedelta(seconds = daily.Interval()),
			inclusive = "left"
		)
	}
	
	daily_data["weather_code"] = daily_weather_code
	daily_moonset = pd.Series(daily_moonset).mask(daily_moonset == missing_int64)
	daily_data["moonset"] = pd.to_datetime(daily_moonset, unit = "s", utc = True)
	daily_moonrise = pd.Series(daily_moonrise).mask(daily_moonrise == missing_int64)
	daily_data["moonrise"] = pd.to_datetime(daily_moonrise, unit = "s", utc = True)
	daily_data["sunshine_duration"] = daily_sunshine_duration
	daily_data["daylight_duration"] = daily_daylight_duration
	daily_data["sunset"] = pd.to_datetime(daily_sunset, unit = "s", utc = True)
	daily_data["sunrise"] = pd.to_datetime(daily_sunrise, unit = "s", utc = True)
	daily_data["temperature_2m_min"] = daily_temperature_2m_min
	daily_data["temperature_2m_max"] = daily_temperature_2m_max
	
	daily_dataframe = pd.DataFrame(data = daily_data)
	print("\nDaily data\n", daily_dataframe)



hourly_dataframe.columns = [col.upper() for col in hourly_dataframe.columns]
daily_dataframe.columns = [col.upper() for col in daily_dataframe.columns]
daily_dataframe["WEATHER_DATE"] = daily_dataframe["DATE"].dt.date
daily_dataframe.drop(columns = ["DATE"], inplace = True)
hourly_dataframe["WEATHER_DATETIME"] = hourly_dataframe["DATE"].dt.strftime("%Y-%m-%d %H:%M:%S")
hourly_dataframe.drop(columns = ["DATE"], inplace = True)

hourly_dataframe["LATITUDE"] = response.Latitude()
hourly_dataframe["LONGITUDE"] = response.Longitude()
daily_dataframe["LATITUDE"] = response.Latitude()
daily_dataframe["LONGITUDE"] = response.Longitude()

daily_dataframe["MOONSET"] = pd.to_datetime(daily_dataframe["MOONSET"], errors = "coerce").dt.strftime("%Y-%m-%d %H:%M:%S")
daily_dataframe["MOONRISE"] = pd.to_datetime(daily_dataframe["MOONRISE"], errors = "coerce").dt.strftime("%Y-%m-%d %H:%M:%S")
daily_dataframe["SUNSET"] = pd.to_datetime(daily_dataframe["SUNSET"], errors = "coerce").dt.strftime("%Y-%m-%d %H:%M:%S")
daily_dataframe["SUNRISE"] = pd.to_datetime(daily_dataframe["SUNRISE"], errors = "coerce").dt.strftime("%Y-%m-%d %H:%M:%S")



snowflake_connection.write_pandas(hourly_dataframe, "HOURLY_WEATHER_DATA", auto_create_table=False, overwrite=True)    
snowflake_connection.write_pandas(daily_dataframe, "DAILY_WEATHER_DATA", auto_create_table=False, overwrite=True)

