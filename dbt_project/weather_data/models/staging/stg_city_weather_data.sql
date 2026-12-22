with source as (
    select * from {{ source('weather_data', 'indian_city') }}
),

renamed as (
    select
        city as city_name,
        admin_name as state_name,
        country,
        round(lat, 1) as latitude,
        round(lng, 1) as longitude,
        population as total_population,
        population_proper as main_city_population
    from source
)

select * from renamed
