{#
  Khai bao khoa chinh (PK) va khoa ngoai (FK) cho star schema o lop Gold.
  - PK/FK tren Databricks la "informational": khong chan du lieu sai (dbt test lo viec do),
    nhung giup ve ERD trong Catalog Explorer, giup Power BI tu noi bang va toi uu truy van.
  - on-run-start: go PK/FK cu de dbt dung lai bang khong bi vuong rang buoc
  - on-run-end:   gan lai PK/FK sau khi cac bang da dung xong
#}

{% macro gold_relation(name) %}
    {{ return(adapter.get_relation(
        database=target.database,
        schema=target.schema ~ '_gold',
        identifier=name)) }}
{% endmacro %}


{% macro drop_star_schema_constraints() %}
    {% if execute %}
        {% for dim in ['dim_date', 'dim_customer', 'dim_product', 'dim_store', 'fact_sales'] %}
            {% set rel = gold_relation(dim) %}
            {% if rel %}
                {# CASCADE: go PK va ca cac FK dang tro toi PK nay #}
                {% do run_query('alter table ' ~ rel ~ ' drop primary key if exists cascade') %}
            {% endif %}
        {% endfor %}
    {% endif %}
{% endmacro %}


{% macro apply_star_schema_constraints() %}
    {% if execute %}
        {% set dims = {
            'dim_date': 'date_sk',
            'dim_customer': 'customer_sk',
            'dim_product': 'product_sk',
            'dim_store': 'store_sk'
        } %}
        {% set fact = gold_relation('fact_sales') %}

        {% for dim, pk in dims.items() %}
            {% set rel = gold_relation(dim) %}
            {% if rel %}
                {# 1) PK cua dimension (cot khoa phai NOT NULL) #}
                {% do run_query('alter table ' ~ rel ~ ' alter column ' ~ pk ~ ' set not null') %}
                {% do run_query('alter table ' ~ rel ~ ' drop primary key if exists cascade') %}
                {% do run_query('alter table ' ~ rel ~ ' add constraint pk_' ~ dim ~ ' primary key (' ~ pk ~ ')') %}

                {# 2) FK tu fact_sales sang dimension nay #}
                {% if fact %}
                    {% do run_query('alter table ' ~ fact ~ ' add constraint fk_fact_sales_' ~ dim
                        ~ ' foreign key (' ~ pk ~ ') references ' ~ rel ~ ' (' ~ pk ~ ')') %}
                {% endif %}
            {% endif %}
        {% endfor %}

        {# 3) PK cua fact #}
        {% if fact %}
            {% do run_query('alter table ' ~ fact ~ ' alter column sales_sk set not null') %}
            {% do run_query('alter table ' ~ fact ~ ' drop primary key if exists cascade') %}
            {% do run_query('alter table ' ~ fact ~ ' add constraint pk_fact_sales primary key (sales_sk)') %}
        {% endif %}
    {% endif %}
{% endmacro %}