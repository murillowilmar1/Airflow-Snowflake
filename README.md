🚀 Modern Data Platform
Airflow + Snowflake (Enterprise Architecture)

![alt text](image.png)

# 🚀 Modern Data Platform

Proyecto de plataforma moderna de datos usando:

- 🐳 Docker  
- 🌬 Apache Airflow 2.8  
- ❄ Snowflake  
- 🏗 Arquitectura por capas (RAW → STAGING → INTERMEDIATE → MARTS)  
- ⚡ Orquestación con paralelismo  

---

# 📂 Estructura del Proyecto

```bash
modern-data-platform/
│
├── airflow/
│   ├── dags/
│   ├── logs/
│   ├── plugins/
│   ├── Dockerfile
│   └── docker-compose.yml
│
└── README.md
```

---

# 🐳 1️⃣ Requisitos Previos

Instalar:

- Docker Desktop (Windows/Mac)
- Git
- Cuenta Snowflake activa

Verificar instalación:

```bash
docker --version
docker compose version
```

---

# 🏗 2️⃣ Crear Estructura Base

```bash
mkdir modern-data-platform
cd modern-data-platform
mkdir airflow
cd airflow
mkdir dags logs plugins
```

---

# 🐳 3️⃣ Dockerfile (Instalar Providers)

Crear archivo `Dockerfile`:

```dockerfile
FROM apache/airflow:2.8.1

USER airflow
RUN pip install --no-cache-dir apache-airflow-providers-snowflake
```

---

# ⚙ 4️⃣ docker-compose.yml

Crear archivo `docker-compose.yml`:

```yaml
services:

  postgres:
    image: postgres:13
    container_name: airflow-postgres
    environment:
      POSTGRES_USER: airflow
      POSTGRES_PASSWORD: airflow
      POSTGRES_DB: airflow
    volumes:
      - postgres-db-volume:/var/lib/postgresql/data

  airflow-init:
    build: .
    container_name: airflow-init
    depends_on:
      - postgres
    environment:
      AIRFLOW__CORE__EXECUTOR: LocalExecutor
      AIRFLOW__DATABASE__SQL_ALCHEMY_CONN: postgresql+psycopg2://airflow:airflow@postgres/airflow
      AIRFLOW__CORE__LOAD_EXAMPLES: "false"
    volumes:
      - ./dags:/opt/airflow/dags
      - ./logs:/opt/airflow/logs
      - ./plugins:/opt/airflow/plugins
    entrypoint: >
      bash -c "
      airflow db init &&
      airflow users create
        --username admin
        --firstname Admin
        --lastname User
        --role Admin
        --email admin@example.com
        --password admin123
      "

  airflow-webserver:
    build: .
    container_name: airflow-webserver
    depends_on:
      - postgres
      - airflow-init
    environment:
      AIRFLOW__CORE__EXECUTOR: LocalExecutor
      AIRFLOW__DATABASE__SQL_ALCHEMY_CONN: postgresql+psycopg2://airflow:airflow@postgres/airflow
      AIRFLOW__CORE__LOAD_EXAMPLES: "false"
    volumes:
      - ./dags:/opt/airflow/dags
      - ./logs:/opt/airflow/logs
      - ./plugins:/opt/airflow/plugins
    ports:
      - "8080:8080"
    command: webserver

  airflow-scheduler:
    build: .
    container_name: airflow-scheduler
    depends_on:
      - postgres
      - airflow-init
    environment:
      AIRFLOW__CORE__EXECUTOR: LocalExecutor
      AIRFLOW__DATABASE__SQL_ALCHEMY_CONN: postgresql+psycopg2://airflow:airflow@postgres/airflow
      AIRFLOW__CORE__LOAD_EXAMPLES: "false"
    volumes:
      - ./dags:/opt/airflow/dags
      - ./logs:/opt/airflow/logs
      - ./plugins:/opt/airflow/plugins
    command: scheduler

volumes:
  postgres-db-volume:
```

---

# 🚀 5️⃣ Levantar la Plataforma

Desde la carpeta `airflow`:

```bash
docker compose build --no-cache
docker compose up -d
```

Ver contenedores activos:

```bash
docker ps
```

---

# 🌐 6️⃣ Acceder a Airflow

Abrir en navegador:

```
http://localhost:8080
```

Credenciales:

- Usuario: `admin`
- Password: `admin123`

---

# ❄ 7️⃣ Configurar Snowflake

Conectarse como `ACCOUNTADMIN` y ejecutar:

```sql
CREATE ROLE AIRFLOW_ROLE;

CREATE USER AIRFLOW_USER
  PASSWORD = 'Airflow123!'
  DEFAULT_ROLE = AIRFLOW_ROLE
  DEFAULT_WAREHOUSE = SNOWFLAKE_LEARNING_WH
  MUST_CHANGE_PASSWORD = FALSE;

GRANT ROLE AIRFLOW_ROLE TO USER AIRFLOW_USER;

GRANT USAGE ON WAREHOUSE SNOWFLAKE_LEARNING_WH TO ROLE AIRFLOW_ROLE;
GRANT USAGE ON DATABASE DBT_DEMO TO ROLE AIRFLOW_ROLE;
GRANT USAGE ON SCHEMA DBT_DEMO.PUBLIC TO ROLE AIRFLOW_ROLE;
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA DBT_DEMO.PUBLIC TO ROLE AIRFLOW_ROLE;
```

---

# 🔌 8️⃣ Crear Conexión Snowflake en Airflow

Ir a:

**Admin → Connections**

Configurar:

- Conn Id: `snowflake_default`
- Conn Type: `Snowflake`
- Login: `AIRFLOW_USER`
- Password: `Airflow123!`

Extra JSON:

```json
{
  "account": "yoa58696.eastus2.azure",
  "warehouse": "SNOWFLAKE_LEARNING_WH",
  "database": "DBT_DEMO",
  "role": "AIRFLOW_ROLE"
}
```

---

# 📦 9️⃣ Agregar Nuevos Providers

### Paso 1 — Editar Dockerfile

```dockerfile
RUN pip install apache-airflow-providers-<servicio>
```

Ejemplos:

- Snowflake → apache-airflow-providers-snowflake  
- HTTP → apache-airflow-providers-http  
- Postgres → apache-airflow-providers-postgres  
- dbt Cloud → apache-airflow-providers-dbt-cloud  

### Paso 2 — Rebuild completo

```bash
docker compose down -v
docker compose build --no-cache
docker compose up -d
```

### Paso 3 — Verificar instalación

```bash
docker exec -it airflow-webserver bash -c "python -c 'import airflow.providers.snowflake'"
```

---

# 🏗 Arquitectura Implementada

```
INPUT
  ↓
RAW
  ↓
STAGING
  ↓
INTERMEDIATE
  ↓
MARTS
```

Características:

- TaskGroup
- Paralelismo
- Dependencias explícitas
- Orquestación completa en Snowflake

---

# 🔄 Comandos Útiles

Reiniciar:

```bash
docker compose restart
```

Entrar al contenedor:

```bash
docker exec -it airflow-webserver bash
```

Listar usuarios:

```bash
airflow users list
```

---

# 🎯 Resultado Final

✔ Plataforma reproducible  
✔ Arquitectura moderna  
✔ Orquestación real  
✔ Separación por capas  
✔ Paralelismo  
✔ Snowflake como Data Warehouse  
✔ Infraestructura lista para escalar  
