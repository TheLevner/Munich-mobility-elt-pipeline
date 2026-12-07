COMPOSE := /snap/bin/docker-compose

.PHONY: up down restart ps logs bi-up bi-down dbt-run dbt-test dbt-docs

up:
	$(COMPOSE) up -d

down:
	$(COMPOSE) down

restart:
	$(COMPOSE) down && $(COMPOSE) up -d

ps:
	$(COMPOSE) ps

logs:
	$(COMPOSE) logs -f --tail=100

bi-up:
	$(COMPOSE) --profile bi up -d metabase

bi-down:
	$(COMPOSE) --profile bi stop metabase

dbt-run:
	$(COMPOSE) exec airflow-webserver dbt run --project-dir /opt/airflow/dbt --profiles-dir /opt/airflow/dbt

dbt-test:
	$(COMPOSE) exec airflow-webserver dbt test --project-dir /opt/airflow/dbt --profiles-dir /opt/airflow/dbt

dbt-docs:
	$(COMPOSE) exec airflow-webserver dbt docs generate --project-dir /opt/airflow/dbt --profiles-dir /opt/airflow/dbt