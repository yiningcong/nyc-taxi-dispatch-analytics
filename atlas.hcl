# Atlas configuration for database migrations
# Uses SQLAlchemy for schema introspection on ORM models
# dbt-managed tables are excluded from Atlas scope

variable "server" {
  type = string
  default = "localhost"
}

variable "port" {
  type = number
  default = 5432
}

variable "user" {
  type = string
  default = "postgres"
}

variable "password" {
  type = string
  default = "postgres"
}

variable "schema" {
  type = string
  default = "ingestion,dispatch"
}

variable "db_name" {
  type = string
  default = "dispatch_analytics_db"
}

variable "ssl" {
  type = string
  default = "disable"
}

# SQLAlchemy introspection - reads ORM models from src/models/sqlalchemy_models.py
data "external_schema" "sqlalchemy" {
  program = [
    "sh", "-c",
    "PYTHONPATH=. atlas-provider-sqlalchemy --path ./src/models/sqlalchemy_models.py --dialect postgresql"
  ]
}

env "dev" {
  src  = data.external_schema.sqlalchemy.url
  url  = "postgres://${var.user}:${var.password}@${var.server}:${var.port}/${var.db_name}?search_path=ingestion,dispatch&sslmode=${var.ssl}"
  dev  = "postgres://${var.user}:${var.password}@${var.server}:${var.port}/${var.db_name}?search_path=ingestion,dispatch&sslmode=${var.ssl}"

  # Exclude dbt-managed tables (preprocessed and calculations/dispatch models)
  exclude = [
    "prep_zone_activity",
    "prep_zone_supply",
    "zone_hotspot",
    "dispatch_demand_forecast",
    "driver_shift_assignment",
  ]

  migration {
    dir = "file://migrations"
    exclude = [
      "prep_zone_activity",
      "prep_zone_supply",
      "zone_hotspot",
      "dispatch_demand_forecast",
      "driver_shift_assignment",
    ]
  }

  format {
    migrate {
      diff = "{{ sql . \"  \" }}"
    }
  }
}

env "test" {
  src  = data.external_schema.sqlalchemy.url
  url  = "postgres://${var.user}:${var.password}@${var.server}:${var.port}/${var.db_name}_test?search_path=ingestion,dispatch&sslmode=${var.ssl}"
  dev  = "postgres://${var.user}:${var.password}@${var.server}:${var.port}/${var.db_name}_test?search_path=ingestion,dispatch&sslmode=${var.ssl}"

  exclude = [
    "prep_zone_activity",
    "prep_zone_supply",
    "zone_hotspot",
    "dispatch_demand_forecast",
    "driver_shift_assignment",
  ]

  migration {
    dir = "file://migrations"
    exclude = [
      "prep_zone_activity",
      "prep_zone_supply",
      "zone_hotspot",
      "dispatch_demand_forecast",
      "driver_shift_assignment",
    ]
  }
}

env "prod" {
  src  = data.external_schema.sqlalchemy.url
  url  = "postgres://${var.user}:${var.password}@${var.server}:${var.port}/${var.db_name}?search_path=ingestion,dispatch&sslmode=${var.ssl}"

  exclude = [
    "prep_zone_activity",
    "prep_zone_supply",
    "zone_hotspot",
    "dispatch_demand_forecast",
    "driver_shift_assignment",
  ]

  migration {
    dir = "file://migrations"
    exclude = [
      "prep_zone_activity",
      "prep_zone_supply",
      "zone_hotspot",
      "dispatch_demand_forecast",
      "driver_shift_assignment",
    ]
  }
}
