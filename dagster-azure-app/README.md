# Dagster Azure ETL App

A minimal Dagster application demonstrating a complete ETL pipeline deployed on Azure. This app extracts data from a public API, transforms it using DuckDB, and loads it to Azure SQL Database.

## Architecture

- **Extract**: Fetches user and post data from JSONPlaceholder API
- **Transform**: Joins and aggregates data in DuckDB (persisted to file)
- **Load**: Pushes transformed data to Azure SQL Database
- **Storage**: PostgreSQL for Dagster metadata (runs/events)
- **Deployment**: Docker containerized, deployed to Azure App Service

## Prerequisites

- **Python 3.11+** and **uv** package manager
- **Docker** and **Docker Compose**
- **Azure CLI** installed and authenticated
- **Azure Subscription** with permissions to create resources

## Project Structure

```
dagster-azure-app/
├── dagster_app/
│   ├── __init__.py
│   ├── assets.py          # ETL assets (extract, transform, load)
│   ├── resources.py       # DuckDB and Azure SQL resources
│   └── definitions.py     # Dagster definitions
├── data/                  # DuckDB persistence directory
├── Dockerfile             # Production container
├── docker-compose.yml     # Local development setup
├── pyproject.toml         # uv project configuration
└── README.md
```

## Local Development Setup

### 1. Install Dependencies

```bash
# Install uv if you haven't already
curl -LsSf https://astral.sh/uv/install.sh | sh

# Install project dependencies
uv pip install -e .
```

### 2. Configure Environment Variables

```bash
# Copy example env file
cp .env.example .env

# Edit .env with your Azure SQL credentials (see Azure Setup section)
```

### 3. Run with Docker Compose (Recommended)

This starts both Dagster and PostgreSQL:

```bash
docker-compose up --build
```

Access Dagster UI at: **http://localhost:3000**

### 4. Alternative: Run with `dagster dev`

If you want to run locally without Docker:

```bash
# Start a PostgreSQL instance separately, or use SQLite by creating dagster.yaml
dagster dev -m dagster_app
```

## Azure Setup

### Step 1: Create Azure SQL Database

```bash
# Set variables
RESOURCE_GROUP="dagster-rg"
LOCATION="eastus"
SQL_SERVER="dagster-sql-$(openssl rand -hex 4)"
SQL_DB="dagsterdb"
SQL_ADMIN="dagsteradmin"
SQL_PASSWORD="YourSecurePassword123!"  # Change this!

# Create resource group
az group create --name $RESOURCE_GROUP --location $LOCATION

# Create SQL Server
az sql server create \
  --name $SQL_SERVER \
  --resource-group $RESOURCE_GROUP \
  --location $LOCATION \
  --admin-user $SQL_ADMIN \
  --admin-password $SQL_PASSWORD

# Create SQL Database (Basic tier for testing)
az sql db create \
  --resource-group $RESOURCE_GROUP \
  --server $SQL_SERVER \
  --name $SQL_DB \
  --service-objective Basic

# Allow Azure services to access the server
az sql server firewall-rule create \
  --resource-group $RESOURCE_GROUP \
  --server $SQL_SERVER \
  --name AllowAzureServices \
  --start-ip-address 0.0.0.0 \
  --end-ip-address 0.0.0.0

# Get your public IP and allow access
MY_IP=$(curl -s ifconfig.me)
az sql server firewall-rule create \
  --resource-group $RESOURCE_GROUP \
  --server $SQL_SERVER \
  --name AllowMyIP \
  --start-ip-address $MY_IP \
  --end-ip-address $MY_IP

# Save connection info
echo "Azure SQL Server: ${SQL_SERVER}.database.windows.net"
echo "Database: $SQL_DB"
echo "Username: $SQL_ADMIN"
echo "Password: $SQL_PASSWORD"
```

### Step 2: Create Azure Database for PostgreSQL (Dagster Metadata)

```bash
# Set variables
PG_SERVER="dagster-pg-$(openssl rand -hex 4)"
PG_DB="dagster"
PG_ADMIN="dagsteradmin"
PG_PASSWORD="YourSecurePassword123!"  # Change this!

# Create PostgreSQL Flexible Server
az postgres flexible-server create \
  --name $PG_SERVER \
  --resource-group $RESOURCE_GROUP \
  --location $LOCATION \
  --admin-user $PG_ADMIN \
  --admin-password $PG_PASSWORD \
  --sku-name Standard_B1ms \
  --tier Burstable \
  --version 16 \
  --storage-size 32 \
  --public-access 0.0.0.0-255.255.255.255

# Create database
az postgres flexible-server db create \
  --resource-group $RESOURCE_GROUP \
  --server-name $PG_SERVER \
  --database-name $PG_DB

# Save connection info
echo "PostgreSQL Server: ${PG_SERVER}.postgres.database.azure.com"
echo "Database: $PG_DB"
echo "Username: $PG_ADMIN"
echo "Password: $PG_PASSWORD"
```

### Step 3: Create Azure Container Registry (Optional but Recommended)

```bash
ACR_NAME="dagsteracr$(openssl rand -hex 4)"

# Create container registry
az acr create \
  --resource-group $RESOURCE_GROUP \
  --name $ACR_NAME \
  --sku Basic \
  --admin-enabled true

# Get ACR credentials
az acr credential show --name $ACR_NAME --resource-group $RESOURCE_GROUP

# Build and push Docker image
az acr build --registry $ACR_NAME --image dagster-app:latest .
```

### Step 4: Deploy to Azure App Service

```bash
APP_NAME="dagster-app-$(openssl rand -hex 4)"

# Create App Service Plan (Linux, Basic tier)
az appservice plan create \
  --name dagster-plan \
  --resource-group $RESOURCE_GROUP \
  --location $LOCATION \
  --is-linux \
  --sku B1

# Create Web App with container
az webapp create \
  --resource-group $RESOURCE_GROUP \
  --plan dagster-plan \
  --name $APP_NAME \
  --deployment-container-image-name ${ACR_NAME}.azurecr.io/dagster-app:latest

# Configure ACR credentials
ACR_USERNAME=$(az acr credential show --name $ACR_NAME --query username -o tsv)
ACR_PASSWORD=$(az acr credential show --name $ACR_NAME --query "passwords[0].value" -o tsv)

az webapp config container set \
  --name $APP_NAME \
  --resource-group $RESOURCE_GROUP \
  --docker-registry-server-url https://${ACR_NAME}.azurecr.io \
  --docker-registry-server-user $ACR_USERNAME \
  --docker-registry-server-password $ACR_PASSWORD

# Set environment variables
az webapp config appsettings set \
  --resource-group $RESOURCE_GROUP \
  --name $APP_NAME \
  --settings \
    DAGSTER_POSTGRES_USER=$PG_ADMIN \
    DAGSTER_POSTGRES_PASSWORD=$PG_PASSWORD \
    DAGSTER_POSTGRES_HOST=${PG_SERVER}.postgres.database.azure.com \
    DAGSTER_POSTGRES_PORT=5432 \
    DAGSTER_POSTGRES_DB=$PG_DB \
    DUCKDB_PATH=/home/data/dagster.duckdb \
    AZURE_SQL_SERVER=${SQL_SERVER}.database.windows.net \
    AZURE_SQL_DATABASE=$SQL_DB \
    AZURE_SQL_USERNAME=$SQL_ADMIN \
    AZURE_SQL_PASSWORD=$SQL_PASSWORD \
    WEBSITES_PORT=3000

# Configure startup command for production
az webapp config set \
  --resource-group $RESOURCE_GROUP \
  --name $APP_NAME \
  --startup-file "sh -c 'echo \"storage:\n  postgres:\n    postgres_db:\n      username: \$DAGSTER_POSTGRES_USER\n      password: \$DAGSTER_POSTGRES_PASSWORD\n      hostname: \$DAGSTER_POSTGRES_HOST\n      db_name: \$DAGSTER_POSTGRES_DB\n      port: \$DAGSTER_POSTGRES_PORT\" > /app/dagster_home/dagster.yaml && dagster-webserver -h 0.0.0.0 -p 3000 -m dagster_app & dagster-daemon run'"

# Get the app URL
echo "Dagster UI: https://${APP_NAME}.azurewebsites.net"
```

## Usage

### Running Assets Locally

1. Open Dagster UI: http://localhost:3000
2. Navigate to Assets
3. Select all three assets: `extract_data`, `transform_data`, `load_data`
4. Click "Materialize selected"
5. Monitor the run in the Runs tab

### Verifying Data in Azure SQL

```bash
# Connect with Azure CLI
az sql db query \
  --server $SQL_SERVER \
  --database $SQL_DB \
  --admin-user $SQL_ADMIN \
  --admin-password $SQL_PASSWORD \
  --query "SELECT * FROM user_post_summary"
```

Or use Azure Data Studio / SQL Server Management Studio:
- Server: `${SQL_SERVER}.database.windows.net`
- Database: `dagsterdb`
- Table: `user_post_summary`

## Troubleshooting

### Docker Compose Issues

```bash
# View logs
docker-compose logs -f

# Restart services
docker-compose down && docker-compose up --build
```

### Azure App Service Issues

```bash
# View logs
az webapp log tail --name $APP_NAME --resource-group $RESOURCE_GROUP

# SSH into container
az webapp ssh --name $APP_NAME --resource-group $RESOURCE_GROUP

# Restart app
az webapp restart --name $APP_NAME --resource-group $RESOURCE_GROUP
```

### Database Connection Issues

- Ensure firewall rules allow your IP
- Verify credentials in environment variables
- Check PostgreSQL requires SSL (might need `sslmode=require` in connection string)

## Cost Considerations

**Development/Testing (estimated $30-50/month):**
- App Service: B1 Basic tier (~$13/month)
- Azure SQL: Basic tier (~$5/month)
- PostgreSQL: Burstable B1ms (~$12/month)
- Container Registry: Basic tier (~$5/month)

**To minimize costs:**
- Use Free tier App Service (F1) with limitations
- Delete resources when not in use: `az group delete --name $RESOURCE_GROUP`

## Production Considerations

1. **Secrets Management**: Use Azure Key Vault for credentials
2. **Monitoring**: Enable Application Insights for App Service
3. **Scaling**: Upgrade App Service plan for production workloads
4. **Backup**: Configure automated backups for databases
5. **CI/CD**: Set up GitHub Actions or Azure DevOps pipelines
6. **Persistent Storage**: Mount Azure Files for DuckDB if using multiple instances
7. **Daemon**: Run dagster-daemon separately for scheduled runs

## Next Steps

- Add schedules/sensors for automatic runs
- Implement data quality checks with Dagster asset checks
- Add more complex transformations
- Set up CI/CD pipeline
- Configure alerts and monitoring

## License

MIT
