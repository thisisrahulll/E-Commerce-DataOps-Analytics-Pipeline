# Screenshots Directory
# E-Commerce DataOps & Analytics Pipeline

This directory contains screenshots documenting the cloud UI configurations and pipeline execution.

## Required Screenshots

### Azure Portal
- `azure-portal.png` - Azure resource group and services
- `azure-storage.png` - Data Lake Storage containers
- `azure-databricks.png` - Databricks workspace

### Azure Databricks
- `databricks-workspace.png` - Databricks workspace overview
- `databricks-cluster.png` - Cluster configuration
- `databricks-notebooks.png` - Notebook list
- `databricks-execution.png` - Successful notebook execution
- `databricks-data.png` - Sample output data

### Apache Airflow
- `airflow-dag.png` - DAG visualization
- `airflow-success.png` - Successful DAG run
- `airflow-tasks.png` - Task dependencies
- `airflow-logs.png` - Task execution logs

### Docker
- `docker-containers.png` - Running containers
- `docker-compose.png` - Docker Compose status
- `docker-logs.png` - Service logs

### Files.io
- `filesio-transfer.png` - File transfer process
- `filesio-dataset.png` - Dataset upload

### API Service
- `api-response.png` - API endpoint response
- `api-documentation.png` - API documentation

### SQL Database
- `sql-tables.png` - Database tables
- `sql-query.png` - Query execution

### MongoDB
- `mongodb-collections.png` - MongoDB collections
- `mongodb-data.png` - Sample data

## Screenshot Guidelines

### Naming Convention
- Use lowercase with hyphens
- Include component name
- Example: `azure-portal.png`

### Resolution
- Minimum: 1920x1080
- Format: PNG
- Quality: High

### Content
- Show relevant UI elements
- Include timestamps if available
- Highlight important configurations

## Adding Screenshots

1. Take screenshots of cloud UI configurations
2. Save to this directory
3. Update README.md with screenshot references
4. Commit to version control

## Example README Reference

```markdown
## Screenshots

### Azure Portal
![Azure Portal](screenshots/azure/azure-portal.png)

### Databricks Workspace
![Databricks Workspace](screenshots/databricks/databricks-workspace.png)

### Airflow DAG
![Airflow DAG](screenshots/airflow/airflow-dag.png)
```

## Screenshot Tools

### Recommended Tools
- **Windows**: Snipping Tool, Print Screen
- **Mac**: Cmd+Shift+4, Skitch
- **Linux**: Flameshot, Shutter
- **Browser**: Built-in screenshot tools

### Annotation Tools
- **Draw.io**: For architecture diagrams
- **Snagit**: For advanced annotations
- **Greenshot**: For quick annotations

## Documentation

### What to Document
1. **Azure Resources**: Resource group, storage accounts, Databricks workspace
2. **Databricks Configuration**: Cluster setup, notebook execution
3. **Airflow Pipeline**: DAG structure, task dependencies, execution
4. **Docker Services**: Container status, service health
5. **Data Flow**: Ingestion, transformation, loading steps
6. **API Endpoints**: Response examples, documentation

### How to Document
1. Take screenshots during setup and execution
2. Add annotations to highlight important elements
3. Include timestamps and status indicators
4. Document both success and error states

## Privacy and Security

### Sensitive Information
- **Never screenshot**: API keys, passwords, connection strings
- **Always blur**: Account numbers, email addresses
- **Remove**: Personal information, internal URLs

### Safe to Screenshot
- Azure resource names
- Databricks cluster configurations
- Airflow DAG structures
- Docker container status
- API response formats
- Database schemas

## Maintenance

### Regular Updates
- Update screenshots after changes
- Remove outdated screenshots
- Keep documentation current
- Archive old screenshots

### Version Control
- Commit screenshots with changes
- Use meaningful commit messages
- Include screenshot updates in PRs

This directory provides visual documentation of the E-Commerce DataOps & Analytics Pipeline setup and execution.
