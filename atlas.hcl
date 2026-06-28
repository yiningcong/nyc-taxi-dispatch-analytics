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

# SQLAlchemy introspection - reads ingestion-only ORM models (src/models/ingestion/).
# Atlas manages the ingestion schema only.
# The dispatch schema (zone_hotspot, dispatch_demand_forecast, etc.) is fully dbt-managed.
data "external_schema" "sqlalchemy" {
  program = [
    "sh", "-c",
    "PYTHONPATH=. atlas-provider-sqlalchemy --path ./src/models/ingestion --dialect postgresql"
  ]
}

env "dev" {
  src  = data.external_schema.sqlalchemy.url
  url  = "postgres://${var.user}:${var.password}@${var.server}:${var.port}/${var.db_name}?search_path=ingestion&sslmode=${var.ssl}"
  dev  = "postgres://${var.user}:${var.password}@${var.server}:${var.port}/${var.db_name}_atlas?search_path=ingestion&sslmode=${var.ssl}"

  migration {
    dir = "file://migrations"
  }

  format {
    migrate {
      diff = "{{ sql . \"  \" }}"
    }
  }
}

env "test" {
  src  = data.external_schema.sqlalchemy.url
  url  = "postgres://${var.user}:${var.password}@${var.server}:${var.port}/${var.db_name}_test?search_path=ingestion&sslmode=${var.ssl}"
  dev  = "postgres://${var.user}:${var.password}@${var.server}:${var.port}/${var.db_name}_atlas?search_path=ingestion&sslmode=${var.ssl}"

  migration {
    dir = "file://migrations"
  }
}

env "prod" {
  src  = data.external_schema.sqlalchemy.url
  url  = "postgres://${var.user}:${var.password}@${var.server}:${var.port}/${var.db_name}?search_path=ingestion&sslmode=${var.ssl}"

  migration {
    dir = "file://migrations"
  }
}
