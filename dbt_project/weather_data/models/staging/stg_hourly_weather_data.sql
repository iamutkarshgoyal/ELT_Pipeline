with source as (
    select * from {{ ref('stg_city_weather_data') }}
),

hourly as (
    select
        s.city_name,
        s.state_name,
        s.country,
        date_trunc(day, h.weather_datetime)::date as date,
        time(h.weather_datetime) as hourly_timestamp,
        concat(round(h.temperature_2m, 2), '°C') as temperature,
        concat(round(h.relative_humidity_2m, 2), '%') as humidity,
        concat(round(h.wind_speed_10m, 2), ' km/h') as wind_speed

    from source s
    right join {{ source('weather_data', 'hourly_weather_data') }} h
        on round(s.latitude, 1) = round(h.latitude, 1)    
        and round(s.longitude, 1) = round(h.longitude, 1)
)

select * from hourly