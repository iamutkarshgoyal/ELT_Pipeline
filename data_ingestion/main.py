import openmeteo_requests

import argparse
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


# Setup the Open-Meteo API client with cache and retry on error
cache_session = requests_cache.CachedSession('.cache', expire_after = 3600)
retry_session = retry(cache_session, retries = 5, backoff_factor = 0.2)
openmeteo = openmeteo_requests.Client(session = retry_session)

# Make sure all required weather variables are listed here
# The order of variables in hourly or daily is important to assign them correctly below
url = os.getenv("url")
params = {
	"latitude": [26.8393, 13.0878, 12.9719, 19.0728, 26.8393, 40.7143, 51.5085, 30.8646, 40, 39.9075, 35.6895, 33.7307, 33.7215, 31.1044, 26.1356, 15.4957, 34.165, 25.5941, 30.7363, -14.6047, 22.7179, -78.1586, 48.8534, 46, 41.5575, 42.8333, 38.8951, 41.1898, 33.9534, 41.8919, -10],
	"longitude": [80.9231, 80.2785, 77.5937, 72.8826, 80.9231, -74.006, -0.1257, -83.5379, -4, 116.3972, 139.6917, 75.1542, 73.0433, 77.1666, 91.8007, 73.8262, 77.584, 85.1356, 76.7884, 38.4811, 75.8333, 16.4063, 2.3488, 2, -89.4609, 12.8333, -77.0364, -87.5262, -117.3962, 12.5113, -75.25],
	"daily": ["weather_code", "moonset", "moonrise", "sunshine_duration", "sunrise", "temperature_2m_min", "temperature_2m_max", "sunset", "daylight_duration"],
	"hourly": ["temperature_2m", "relative_humidity_2m", "dew_point_2m", "rain", "weather_code", "pressure_msl", "visibility", "wind_speed_10m"],
	"models": "best_match",
	"current": ["temperature_2m", "relative_humidity_2m", "is_day", "wind_speed_10m", "rain", "weather_code", "pressure_msl"],
	"minutely_15": ["temperature_2m", "rain", "snowfall", "snowfall_height", "relative_humidity_2m", "dew_point_2m", "is_day", "wind_speed_10m"],
	"timezone": "auto",
	"forecast_days": 16,
}
coordinates = list(dict.fromkeys(zip(params["latitude"], params["longitude"])))
params["latitude"] = [latitude for latitude, _ in coordinates]
params["longitude"] = [longitude for _, longitude in coordinates]
responses = openmeteo.weather_api(url, params = params)

# Days without a moonrise or moonset return this value instead of a timestamp
missing_int64 = 9223372036854775807

hourly_dataframes = []
daily_dataframes = []

# Process each unique coordinate pair returned by the API.
for response in responses:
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
		).tz_convert(response.Timezone().decode()).tz_localize(None)
	}
	
	hourly_data["temperature_2m"] = hourly_temperature_2m
	hourly_data["LATITUDE"] = response.Latitude()
	hourly_data["LONGITUDE"] = response.Longitude()
	hourly_data["relative_humidity_2m"] = hourly_relative_humidity_2m
	hourly_data["dew_point_2m"] = hourly_dew_point_2m
	hourly_data["rain"] = hourly_rain
	hourly_data["weather_code"] = hourly_weather_code
	hourly_data["pressure_msl"] = hourly_pressure_msl
	hourly_data["visibility"] = hourly_visibility
	hourly_data["wind_speed_10m"] = hourly_wind_speed_10m
	hourly_dataframe = pd.DataFrame(data = hourly_data)
	hourly_dataframes.append(hourly_dataframe)

	# Process daily data. The order of variables needs to be the same as requested.
	daily = response.Daily()
	daily_weather_code = daily.Variables(0).ValuesAsNumpy()
	daily_moonset = daily.Variables(1).ValuesInt64AsNumpy()
	daily_moonrise = daily.Variables(2).ValuesInt64AsNumpy()
	daily_sunshine_duration = daily.Variables(3).ValuesAsNumpy()
	daily_sunrise = daily.Variables(4).ValuesInt64AsNumpy()
	daily_temperature_2m_min = daily.Variables(5).ValuesAsNumpy()
	daily_temperature_2m_max = daily.Variables(6).ValuesAsNumpy()
	daily_sunset = daily.Variables(7).ValuesInt64AsNumpy()
	daily_daylight_duration = daily.Variables(8).ValuesAsNumpy()
	
	daily_data = {
		"date": pd.date_range(
			start = pd.to_datetime(daily.Time(), unit = "s", utc = True),
			end =  pd.to_datetime(daily.TimeEnd(), unit = "s", utc = True),
			freq = pd.Timedelta(seconds = daily.Interval()),
			inclusive = "left"
		).tz_convert(response.Timezone().decode()).tz_localize(None)
	}
	
	daily_data["weather_code"] = daily_weather_code
	daily_data["LATITUDE"] = response.Latitude()
	daily_data["LONGITUDE"] = response.Longitude()
	daily_moonset = pd.Series(daily_moonset).mask(daily_moonset == missing_int64)
	daily_moonrise = pd.Series(daily_moonrise).mask(daily_moonrise == missing_int64)
	daily_data["moonset"] = daily_moonset
	daily_data["moonrise"] = daily_moonrise
	daily_data["sunrise"] = daily_sunrise
	daily_data["sunset"] = daily_sunset
	daily_data["sunshine_duration"] = daily_sunshine_duration
	daily_data["temperature_2m_min"] = daily_temperature_2m_min
	daily_data["temperature_2m_max"] = daily_temperature_2m_max
	daily_data["daylight_duration"] = daily_daylight_duration
	
	daily_dataframe = pd.DataFrame(data = daily_data)
	daily_dataframes.append(daily_dataframe)

if not hourly_dataframes:
	raise RuntimeError("Open-Meteo returned no weather responses.")

hourly_dataframe = pd.concat(hourly_dataframes, ignore_index=True)
daily_dataframe = pd.concat(daily_dataframes, ignore_index=True)
hourly_dataframe.columns = [col.upper() for col in hourly_dataframe.columns]
daily_dataframe.columns = [col.upper() for col in daily_dataframe.columns]
daily_dataframe["WEATHER_DATE"] = daily_dataframe["DATE"].dt.date
daily_dataframe.drop(columns = ["DATE"], inplace = True)
hourly_dataframe["WEATHER_DATETIME"] = pd.to_datetime(
	hourly_dataframe["DATE"], errors="raise"
).astype("datetime64[ns]")
hourly_dataframe.drop(columns = ["DATE"], inplace = True)


for timestamp_column in ("MOONSET", "MOONRISE", "SUNSET", "SUNRISE"):
	daily_dataframe[timestamp_column] = pd.to_datetime(
		daily_dataframe[timestamp_column], unit="s", errors="coerce"
	)


def _drop_incomplete_rows(name, dataframe):
	"""Remove API rows that cannot be loaded into Snowflake NOT NULL columns."""
	incomplete_rows = dataframe.isna().any(axis=1)
	removed_count = int(incomplete_rows.sum())
	if removed_count:
		print(f"{name}: removed {removed_count} rows containing null values.")
	return dataframe.loc[~incomplete_rows].reset_index(drop=True)


hourly_dataframe = _drop_incomplete_rows("HOURLY_WEATHER_DATA", hourly_dataframe)
daily_dataframe = _drop_incomplete_rows("DAILY_WEATHER_DATA", daily_dataframe)


def _print_dataframe_summary(name, dataframe):
	"""Print schema and missing-value information without exposing row data."""
	print(f"\n{name}: {len(dataframe)} rows")
	print("Column types:")
	print(dataframe.dtypes.to_string())
	null_counts = dataframe.isna().sum()
	null_counts = null_counts[null_counts > 0]
	if null_counts.empty:
		print("Null values: none")
	else:
		print("Null values by column:")
		print(null_counts.to_string())


def _parse_args():
	parser = argparse.ArgumentParser(description="Fetch and load Open-Meteo data.")
	parser.add_argument(
		"--dry-run",
		action="store_true",
		help="Fetch and validate data without connecting to or writing to Snowflake.",
	)
	return parser.parse_args()


args = _parse_args()
if args.dry_run:
	_print_dataframe_summary("HOURLY_WEATHER_DATA", hourly_dataframe)
	_print_dataframe_summary("DAILY_WEATHER_DATA", daily_dataframe)
	print("\nDry run complete; Snowflake was not contacted.")
else:
	snowflake_connection = _connect_to_snowflake()
	snowflake_connection.write_pandas(
		hourly_dataframe,
		"HOURLY_WEATHER_DATA",
		auto_create_table=False,
		overwrite=False,
		use_logical_type=True,
	)
	snowflake_connection.write_pandas(
		daily_dataframe,
		"DAILY_WEATHER_DATA",
		auto_create_table=False,
		overwrite=False,
		use_logical_type=True,
	)

