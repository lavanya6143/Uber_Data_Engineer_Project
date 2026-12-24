# Silver OBT notebook: generates the One Big Table SQL with a Jinja template (metadata-driven)
# The rendered SQL is what goes into transformations/silver_obt.sql in the pipeline.

from jinja2 import Template

jinja_config = [
    {
        "table" : "uber.bronze.stg_rides stg_rides",
        "select" : "stg_rides.*",
        "where" : ""
    },
    {
        "table" : "uber.bronze.map_vehicle_makes map_vehicle_makes",
        "select" : "map_vehicle_makes.vehicle_make",
        "where" : "",
        "on" : "stg_rides.vehicle_make_id = map_vehicle_makes.vehicle_make_id"
    },
    {
        "table" : "uber.bronze.map_vehicle_types map_vehicle_types",
        "select" : "map_vehicle_types.vehicle_type, map_vehicle_types.description, map_vehicle_types.base_rate, map_vehicle_types.per_mile, map_vehicle_types.per_minute",
        "where" : "",
        "on" : "stg_rides.vehicle_type_id = map_vehicle_types.vehicle_type_id"
    },
    {
        "table" : "uber.bronze.map_ride_statuses map_ride_statuses",
        "select" : "map_ride_statuses.ride_status, map_ride_statuses.is_completed",
        "where" : "",
        "on" : "stg_rides.ride_status_id = map_ride_statuses.ride_status_id"
    },
    {
        "table" : "uber.bronze.map_payment_methods map_payment_methods",
        "select" : "map_payment_methods.payment_method, map_payment_methods.is_card, map_payment_methods.requires_auth",
        "where" : "",
        "on" : "stg_rides.payment_method_id = map_payment_methods.payment_method_id"
    },
    {
        "table" : "uber.bronze.map_cities map_cities",
        "select" : "map_cities.city AS pickup_city, map_cities.state, map_cities.region, map_cities.updated_at AS city_updated_at",
        "where" : "",
        "on" : "stg_rides.pickup_city_id = map_cities.city_id"
    },
    {
        "table" : "uber.bronze.map_cancellation_reasons map_cancellation_reasons",
        "select" : "map_cancellation_reasons.cancellation_reason",
        "where" : "",
        "on" : "stg_rides.cancellation_reason_id = map_cancellation_reasons.cancellation_reason_id"
    }
]

jinja_str = """
SELECT
    {% for config in jinja_config %}
        {{ config.select }}
        {% if not loop.last %}
            ,
        {% endif %}
    {% endfor %}

FROM
    {% for config in jinja_config %}
        {% if loop.first %}
            {{ config.table }}
        {% else %}
            LEFT JOIN {{ config.table }} ON {{ config.on }}
        {% endif %}
    {% endfor %}

    {% for config in jinja_config %}
        {% if loop.first %}
            {% if config.where != "" %}
                WHERE
            {% endif %}
        {% endif %}

        {{ config.where }}
        {% if not loop.last %}
            {% if config.where != "" %}
                AND
            {% endif %}
        {% endif %}
    {% endfor %}
"""

template = Template(jinja_str)
rendered_template = template.render(jinja_config=jinja_config)
print(rendered_template)

# Test the generated query
spark.sql(rendered_template).display()
