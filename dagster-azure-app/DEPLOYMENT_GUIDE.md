# Deployment Guide

This guide walks you through deploying the Dagster app to Azure step-by-step.

## Quick Start Checklist

- [ ] Azure CLI installed and authenticated
- [ ] Docker installed
- [ ] Azure subscription with appropriate permissions
- [ ] Decided on resource naming convention

## Deployment Steps

### 1. Set Your Variables

First, customize these variables for your deployment:

```bash
# Resource names (customize these!)
RESOURCE_GROUP="dagster-rg"
LOCATION="eastus"
SQL_SERVER="dagster-sql-$(openssl rand -hex 4)"
SQL_DB="dagsterdb"
SQL_ADMIN="dagsteradmin"
SQL_PASSWORD="YourSecurePassword123!"  # CHANGE THIS!
PG_SERVER="dagster-pg-$(openssl rand -hex 4)"
PG_DB="dagster"
PG_ADMIN="dagsteradmin"
PG_PASSWORD="YourSecurePassword123!"  # CHANGE THIS!
ACR_NAME="dagsteracr$(openssl rand -hex 4)"
APP_NAME="dagster-app-$(openssl rand -hex 4)"
```

### 2. Create Resource Group

```bash
az group create --name $RESOURCE_GROUP --location $LOCATION
```

### 3. Create Azure SQL Database

```bash
# Create SQL Server
az sql server create \
  --name $SQL_SERVER \
  --resource-group $RESOURCE_GROUP \
  --location $LOCATION \
  --admin-user $SQL_ADMIN \
  --admin-password "$SQL_PASSWORD"

# Create Database
az sql db create \
  --resource-group $RESOURCE_GROUP \
  --server $SQL_SERVER \
  --name $SQL_DB \
  --service-objective Basic

# Configure Firewall
az sql server firewall-rule create \
  --resource-group $RESOURCE_GROUP \
  --server $SQL_SERVER \
  --name AllowAzureServices \
  --start-ip-address 0.0.0.0 \
  --end-ip-address 0.0.0.0

# Allow your IP
MY_IP=$(curl -s ifconfig.me)
az sql server firewall-rule create \
  --resource-group $RESOURCE_GROUP \
  --server $SQL_SERVER \
  --name AllowMyIP \
  --start-ip-address $MY_IP \
  --end-ip-address $MY_IP
```

**Save these values:**
```
Azure SQL Server: ${SQL_SERVER}.database.windows.net
Database: dagsterdb
Username: dagsteradmin
```

### 4. Create PostgreSQL Database

```bash
# Create PostgreSQL Server
az postgres flexible-server create \
  --name $PG_SERVER \
  --resource-group $RESOURCE_GROUP \
  --location $LOCATION \
  --admin-user $PG_ADMIN \
  --admin-password "$PG_PASSWORD" \
  --sku-name Standard_B1ms \
  --tier Burstable \
  --version 16 \
  --storage-size 32 \
  --public-access 0.0.0.0-255.255.255.255

# Create Database
az postgres flexible-server db create \
  --resource-group $RESOURCE_GROUP \
  --server-name $PG_SERVER \
  --database-name $PG_DB
```

**Save these values:**
```
PostgreSQL Server: ${PG_SERVER}.postgres.database.azure.com
Database: dagster
Username: dagsteradmin
```

### 5. Create Container Registry

```bash
# Create ACR
az acr create \
  --resource-group $RESOURCE_GROUP \
  --name $ACR_NAME \
  --sku Basic \
  --admin-enabled true

# Build and push image
az acr build --registry $ACR_NAME --image dagster-app:latest .

# Get credentials (save these!)
az acr credential show --name $ACR_NAME --resource-group $RESOURCE_GROUP
```

### 6. Create App Service

```bash
# Create App Service Plan
az appservice plan create \
  --name dagster-plan \
  --resource-group $RESOURCE_GROUP \
  --location $LOCATION \
  --is-linux \
  --sku B1

# Create Web App
az webapp create \
  --resource-group $RESOURCE_GROUP \
  --plan dagster-plan \
  --name $APP_NAME \
  --deployment-container-image-name ${ACR_NAME}.azurecr.io/dagster-app:latest
```

### 7. Configure App Service

```bash
# Set ACR credentials
ACR_USERNAME=$(az acr credential show --name $ACR_NAME --query username -o tsv)
ACR_PASSWORD=$(az acr credential show --name $ACR_NAME --query "passwords[0].value" -o tsv)

az webapp config container set \
  --name $APP_NAME \
  --resource-group $RESOURCE_GROUP \
  --docker-registry-server-url https://${ACR_NAME}.azurecr.io \
  --docker-registry-server-user $ACR_USERNAME \
  --docker-registry-server-password "$ACR_PASSWORD"

# Set environment variables
az webapp config appsettings set \
  --resource-group $RESOURCE_GROUP \
  --name $APP_NAME \
  --settings \
    DAGSTER_POSTGRES_USER=$PG_ADMIN \
    DAGSTER_POSTGRES_PASSWORD="$PG_PASSWORD" \
    DAGSTER_POSTGRES_HOST=${PG_SERVER}.postgres.database.azure.com \
    DAGSTER_POSTGRES_PORT=5432 \
    DAGSTER_POSTGRES_DB=$PG_DB \
    DUCKDB_PATH=/home/data/dagster.duckdb \
    AZURE_SQL_SERVER=${SQL_SERVER}.database.windows.net \
    AZURE_SQL_DATABASE=$SQL_DB \
    AZURE_SQL_USERNAME=$SQL_ADMIN \
    AZURE_SQL_PASSWORD="$SQL_PASSWORD" \
    WEBSITES_PORT=3000

# Set startup command
az webapp config set \
  --resource-group $RESOURCE_GROUP \
  --name $APP_NAME \
  --startup-file "sh -c 'mkdir -p /home/data && echo \"storage:\n  postgres:\n    postgres_db:\n      username: \$DAGSTER_POSTGRES_USER\n      password: \$DAGSTER_POSTGRES_PASSWORD\n      hostname: \$DAGSTER_POSTGRES_HOST\n      db_name: \$DAGSTER_POSTGRES_DB\n      port: \$DAGSTER_POSTGRES_PORT\" > /app/dagster_home/dagster.yaml && dagster-webserver -h 0.0.0.0 -p 3000 -m dagster_app & dagster-daemon run'"
```

### 8. Access Your App

```bash
echo "Dagster UI: https://${APP_NAME}.azurewebsites.net"
```

**Note:** First startup may take 2-3 minutes. If you see "Application Error", wait a moment and refresh.

### 9. Verify Deployment

```bash
# Check app logs
az webapp log tail --name $APP_NAME --resource-group $RESOURCE_GROUP

# Test endpoint
curl https://${APP_NAME}.azurewebsites.net
```

## Updating the Application

### Option 1: Rebuild and Push

```bash
# Make code changes, then:
az acr build --registry $ACR_NAME --image dagster-app:latest .

# Restart app to pull new image
az webapp restart --name $APP_NAME --resource-group $RESOURCE_GROUP
```

### Option 2: Set up CI/CD

1. Configure GitHub secrets:
   - `AZURE_CREDENTIALS`
   - `ACR_USERNAME`
   - `ACR_PASSWORD`

2. Push to main branch - automatic deployment via GitHub Actions

## Monitoring

```bash
# View logs in real-time
az webapp log tail --name $APP_NAME --resource-group $RESOURCE_GROUP

# Download logs
az webapp log download --name $APP_NAME --resource-group $RESOURCE_GROUP

# Check app health
az webapp show --name $APP_NAME --resource-group $RESOURCE_GROUP --query state
```

## Cleanup

To delete all resources and stop incurring costs:

```bash
az group delete --name $RESOURCE_GROUP --yes --no-wait
```

## Troubleshooting

### App won't start
- Check logs: `az webapp log tail --name $APP_NAME --resource-group $RESOURCE_GROUP`
- Verify environment variables are set correctly
- Ensure PostgreSQL allows connections from Azure services

### Can't connect to databases
- Check firewall rules on SQL Server and PostgreSQL
- Verify credentials in environment variables
- Test connection from App Service: `az webapp ssh`

### DuckDB file not persisting
- Check that `/home/data` directory exists in container
- For multi-instance setups, consider Azure Files mount

### Dagster daemon not running
- Check startup command includes both webserver AND daemon
- View logs to see if daemon started successfully

## Production Recommendations

1. **Use Azure Key Vault** for secrets instead of environment variables
2. **Enable Application Insights** for monitoring
3. **Set up auto-scaling** on App Service Plan
4. **Configure automated backups** for databases
5. **Use Azure Files** for persistent DuckDB storage
6. **Implement CI/CD** with GitHub Actions or Azure DevOps
7. **Set up alerts** for failures and performance issues

## Cost Optimization

- Use **Free tier** App Service (F1) for testing (limited hours)
- **Stop resources** when not in use
- Use **Serverless tier** for Azure SQL if workload is intermittent
- Consider **Azure Container Instances** instead of App Service for batch workloads

## Support

For issues specific to:
- **Dagster**: Check [Dagster docs](https://docs.dagster.io)
- **Azure**: Check [Azure documentation](https://docs.microsoft.com/azure)
- **This app**: Open an issue on GitHub
