with source as (
    select * from {{ ref('stg_city_weather_data') }}
),

daily as (
    select
        s.city_name,
        s.state_name,
        s.country,
        date_trunc('day', h.weather_date) as daily_timestamp,
        concat(round(h.temperature_2m_min, 2), '°C') as min_temperature,
        concat(round(h.temperature_2m_max, 2), '°C') as max_temperature,
        time(h.sunrise) as sunrise_time,
        time(h.sunset) as sunset_time,
        time(h.moonrise) as moonrise_time,
        time(h.moonset) as moonset_time

    from source s
    right join {{ source('weather_data', 'daily_weather_data') }} h
        on round(s.latitude, 1) = round(h.latitude, 1)
        and round(s.longitude, 1) = round(h.longitude, 1)
)

select * from daily