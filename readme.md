# Dataform Core

Dataform Core is an open source meta-language to create SQL tables and workflows in BigQuery. Dataform Core extends SQL by providing a dependency management system, automated data quality testing, and data documentation.

Using Dataform Core, data teams can build scalable SQL data transformation pipelines following software engineering best practices, like version control and testing.

For more details, see [how Dataform works](https://cloud.google.com/dataform/docs/overview).

![Data collections and integrations feed into Dataform, which exports this data to BI and analytics tools.](static/images/single-source-of-truth.png?raw=true)

## Get started

### In Google Cloud Platform

Dataform in Google Cloud Platform provides a fully managed experience to build scalable data transformations pipelines in **BigQuery** using SQL. It includes:

- A cloud development environment to develop data assets with SQL and Dataform Core and version control code with GitHub, GitLab, and other Git providers.
- A fully managed, serverless orchestration environment for data pipelines, fully integrated in Google Cloud Platform.

Follow the [quickstart guide](https://cloud.google.com/dataform/docs/quickstart)!

### With the CLI

You can run Dataform locally using the Dataform CLI tool, which can be installed using the following command line. Follow the [CLI guide](https://cloud.google.com/dataform/docs/use-dataform-cli) to get started, or see the [CLI reference](cli/README.md) for all commands and flags.

```
npm i -g @dataform/cli
```

To emit table-level data lineage to Google Cloud Data Lineage during CLI runs, enable `datalineage.googleapis.com` and run `dataform run --emit-lineage` (or set `lineage: { enabled: true }` in `workflow_settings.yaml`). See the [Data Lineage guide](docs/lineage.md) for prerequisites and configuration details.

> **Note on Project Execution & Security:** Dataform compiles SQLX and JavaScript project code using Node.js's native `node:vm` context. While module resolution is scoped to the project directory, `node:vm` is not a security sandbox against untrusted code. Dataform projects execute with the privileges of the local process; only run and compile Dataform projects from trusted sources.

## Useful Links

- [Documentation home page](https://cloud.google.com/dataform).
- [Create tables and views](https://cloud.google.com/dataform/docs/tables).
- [Configure dependencies](https://cloud.google.com/dataform/docs/define-table#define_table_structure_and_dependencies).
- Write [data quality checks](https://cloud.google.com/dataform/docs/assertions).
- Enable [scripting](https://cloud.google.com/dataform/docs/develop-workflows-js) and code re-use with a JavaScript API.
- Import [pre-defined packages](https://dataform-co.github.io/dataform/docs/packages), or create your own.
- Define [BigQuery property graphs](docs/property_graphs.md) using YAML (`graph.yaml`).
- Target [BigQuery Lakehouse (4-part) tables](docs/lakehouse.md) (`project.catalog.namespace.table`).
- Emit table-level [data lineage to Knowledge Catalog](docs/lineage.md).
- View the [Dataform Core package reference](core/README.md) and [Google Cloud Dataform Core reference](https://cloud.google.com/dataform/docs/reference/dataform-core-reference).
- View the [Dataform CLI reference](cli/README.md).
- View the [Dataform configs reference](https://dataform-co.github.io/dataform/docs/reference/configs).

_Note: this readme can also be viewed on https://dataform-co.github.io/dataform._

## Example Projects

- [https://github.com/GoogleCloudPlatform/marketing-data-engine-dataform](https://github.com/GoogleCloudPlatform/marketing-data-engine-dataform).
- [https://github.com/wintermi/movielens-dataform](https://github.com/wintermi/movielens-dataform).
- [https://github.com/wintermi/bqe-dataform](https://github.com/wintermi/bqe-dataform).
- [https://github.com/wintermi/imdb-dataform](https://github.com/wintermi/imdb-dataform).
- [https://github.com/wintermi/fashion-dataform](https://github.com/wintermi/fashion-dataform).
- [https://github.com/G2H/dataform-stackoverflow](https://github.com/G2H/dataform-stackoverflow).
- [https://github.com/karcot1/dataform_deployment_sample](https://github.com/karcot1/dataform_deployment_sample).

## Want to report a bug or request a feature?

- For Dataform Core / open source requests, you can open an [issue](https://github.com/dataform-co/dataform/issues) in GitHub.
- For Dataform in Google Cloud Platform, you can file a bug [here](https://issuetracker.google.com/issues/new?component=1193995&template=1698201), and file feature requests [here](https://issuetracker.google.com/issues/new?component=1193995&template=1713836).

## Want to contribute?

Check out our [contributors guide](https://github.com/dataform-co/dataform/blob/main/contributing.md) to get started with setting up the repo.
