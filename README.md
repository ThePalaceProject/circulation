# Palace Manager

[![Test](https://github.com/ThePalaceProject/circulation/actions/workflows/test.yml/badge.svg)](https://github.com/ThePalaceProject/circulation/actions/workflows/test.yml)
[![Build](https://github.com/ThePalaceProject/circulation/actions/workflows/build.yml/badge.svg)](https://github.com/ThePalaceProject/circulation/actions/workflows/build.yml)
[![codecov](https://codecov.io/github/thepalaceproject/circulation/branch/main/graph/badge.svg?token=T09QW6DLH6)](https://codecov.io/github/thepalaceproject/circulation)
[![Code style: black](https://img.shields.io/badge/code%20style-black-000000.svg)](https://github.com/psf/black)
[![Imports: isort](https://img.shields.io/badge/%20imports-isort-%231674b1?style=flat&labelColor=ef8336)](https://pycqa.github.io/isort/)
[![pre-commit](https://img.shields.io/badge/pre--commit-enabled-brightgreen?logo=pre-commit&logoColor=white)](https://github.com/pre-commit/pre-commit)
![Python: 3.12,3.13,3.14](https://img.shields.io/badge/Python-3.12%20|%203.13%20|%203.14-blue)

Palace Manager is a backend service for digital library systems, maintained by [The Palace Project](https://thepalaceproject.org).

## Documentation

- [Patron Blocking Rules — Allowed Functions](docs/FUNCTIONS.md) —
  Reference for the functions available in patron blocking rule expressions.

## Repository Layout

This repository is a [`uv` workspace](https://docs.astral.sh/uv/concepts/projects/workspaces/). The main
`palace-manager` application lives at the repo root (`src/palace/manager/`). Reusable namespace packages
live under `packages/`:

- [`palace-util`](packages/palace-util/README.md) — shared utilities (exceptions, datetime helpers,
  `LoggerMixin`) under the `palace.util` namespace.
- [`palace-opds`](packages/palace-opds/README.md) — Pydantic models for OPDS 2.0, RWPM, ODL, LCP, and
  Palace extensions under the `palace.opds` namespace.

## Installation

Docker images created from this code are available at:

- [circ-webapp](https://github.com/ThePalaceProject/circulation/pkgs/container/circ-webapp)
- [circ-scripts](https://github.com/ThePalaceProject/circulation/pkgs/container/circ-scripts)
- [circ-exec](https://github.com/ThePalaceProject/circulation/pkgs/container/circ-exec)

Docker images are the preferred way to deploy this code in a production environment.

## Git Branch Workflow

| Branch   | Python Version |
| -------- | -------------- |
| main     | Python 3.12+   |
| python2  | Python 2 (deprecated) |

The default branch is `main`. All bug fixes and new features should branch off from `main`.

**Note:** Python 2 support ended January 1, 2020. The `python2` branch is deprecated and no longer maintained.

## Set Up

### Docker Compose

In order to help quickly set up a development environment, we include a [docker-compose.yml](./docker-compose.yml)
file. This docker-compose file will build the webapp and scripts containers from your local repository and start
those containers along with all the necessary service containers.

You can give this a try by running the following command:

```shell
docker-compose up --build
```

### Python Set Up

#### Homebrew (OSX)

If you do not have Python 3 installed, you can use [Homebrew](https://brew.sh/) to install it by running the command
`brew install python3`.

If you do not yet have Homebrew, you can install it by running the following:

```sh
/bin/bash -c "$(curl -fsSL https://raw.githubusercontent.com/Homebrew/install/HEAD/install.sh)"
```

#### Linux

Most distributions will offer Python packages. On Arch Linux, the following command is sufficient:

```sh
pacman -S python
```

#### uv

This project uses [uv](https://docs.astral.sh/uv/) for Python version management, virtual environment
management, and dependency management.

uv can be installed using the command:

```sh
curl -LsSf https://astral.sh/uv/install.sh | sh
```

More information about installation options can be found in the
[uv documentation](https://docs.astral.sh/uv/getting-started/installation/).

uv can install and manage Python versions for you. To install the version used by this project:

```sh
uv python install 3.12
```

#### direnv (optional, recommended)

[direnv](https://direnv.net/) automatically activates the project's virtual environment when you `cd`
into the directory, so you can run commands like `tox`, `pre-commit`, and `mypy` directly without the
`uv run` prefix.

Install direnv:

```sh
# OSX
brew install direnv

# Linux (Arch)
pacman -S direnv
```

Add the shell hook to your profile (`~/.zshrc` or `~/.bashrc`):

```sh
eval "$(direnv hook zsh)"   # or: eval "$(direnv hook bash)"
```

Create a `.envrc` file in the project root:

```sh
echo 'source .venv/bin/activate' > .envrc
direnv allow
```

Now whenever you enter the project directory the `.venv` is activated automatically, and it deactivates
when you leave. If you use direnv, the `uv run` prefix in the commands below is not needed — you can
call `python`, `tox`, `pre-commit`, etc. directly.

### OpenSearch

Palace now uses OpenSearch for search functionality. Elasticsearch is no longer supported.

#### Docker

We recommend that you run OpenSearch with Docker using the following commands:

```sh
docker run --name opensearch -d --rm -p 9200:9200 -e "discovery.type=single-node" -e "plugins.security.disabled=true" "opensearchproject/opensearch:1"
docker exec opensearch opensearch-plugin -s install analysis-icu
docker restart opensearch
```

### Database

#### Docker

```sh
docker run -d --name pg -e POSTGRES_USER=palace -e POSTGRES_PASSWORD=test -e POSTGRES_DB=circ -p 5432:5432 postgres:16
```

You can run `psql` in the container using the command

```sh
docker exec -it pg psql -U palace circ
```

#### Local

1. Download and install [Postgres](https://www.postgresql.org/download/) if you don't have it already.
2. Use the command `psql` to access the Postgresql client.
3. Within the session, run the following commands:

```sh
CREATE DATABASE circ;
CREATE USER palace with password 'test';
grant all privileges on database circ to palace;
```

### Valkey

[Valkey](https://valkey.io/) is used as the broker for Celery and the caching layer. We run and test
against Valkey, but Redis works as well — Valkey is a protocol- and command-compatible fork of Redis, so
the same `redis://` connection URLs point at either. You can run Valkey with docker using the following
command:

```sh
docker run -d --name valkey -p 6379:6379 valkey/valkey:9.0
```

### Environment variables

#### Database

To let the application know which database to use, set the `SIMPLIFIED_PRODUCTION_DATABASE` environment variable.

```sh
export SIMPLIFIED_PRODUCTION_DATABASE="postgresql://palace:test@localhost:5432/circ"
```

#### OpenSearch

To let the application know which OpenSearch instance to use, you can set the following environment variables:

- `PALACE_SEARCH_URL`: The URL of the OpenSearch instance (**required**).
- `PALACE_SEARCH_INDEX_PREFIX`: The prefix to use for the OpenSearch indices. The default is `circulation-works`.
    This is useful if you want to use the same OpenSearch instance for multiple Circulation Manager instances (optional).
- `PALACE_SEARCH_WRITE_TIMEOUT`: The timeout in seconds to use for indexing and admin operations against the OpenSearch
  instance. The default is `20` (optional).
- `PALACE_SEARCH_READ_TIMEOUT`: The timeout in seconds to use for the user-facing read/search path. The default is `10`
  (optional).
- `PALACE_SEARCH_READ_RETRY_ON_TIMEOUT`: Whether a timed-out read should be retried. Must be `true` for
  `PALACE_SEARCH_READ_MAX_RETRIES` to apply to timeout failures. The default is `false` (optional).
- `PALACE_SEARCH_READ_MAX_RETRIES`: The maximum number of retries for a read before the error is propagated. The
  default is `0` (optional).
- `PALACE_SEARCH_MAXSIZE`: The maximum size of the connection pool to use when connecting to the OpenSearch instance
  (optional).

```sh
export PALACE_SEARCH_URL="http://localhost:9200"
```

#### Celery

We use [Celery](https://docs.celeryproject.org/en/stable/) to run background tasks. To configure Celery, you need to
pass a broker URL and a result backend URL to the application.

- `PALACE_CELERY_BROKER_URL`: The URL of the broker to use for Celery (**required**).
    - For example:
        ```sh
        export PALACE_CELERY_BROKER_URL="redis://localhost:6379/0"
        ```
- `PALACE_CELERY_RESULT_BACKEND`: The URL of the result backend to use for Celery (**required**).
    - For example:
        ```sh
        export PALACE_CELERY_RESULT_BACKEND="redis://localhost:6379/2"
        ```
- `PALACE_CELERY_BROKER_TRANSPORT_OPTIONS_HEALTH_CHECK_INTERVAL`: How often, in seconds, the Celery broker's
    Redis connection is health-checked (PINGed) before reuse, so a connection left stale by a Redis restart is
    transparently re-established. Ignored by the SQS broker. The default is `30` (optional).
- `PALACE_CELERY_REDIS_BACKEND_HEALTH_CHECK_INTERVAL`: How often, in seconds, the Celery result backend's Redis
    connection is health-checked (PINGed) before reuse, with the same effect as above. The default is `30` (optional).
- `PALACE_CELERY_RESULT_BACKEND_ALWAYS_RETRY`: Whether a result-backend write that hits a transient connection
    error is retried, rather than failing a task that has already done its work. The default is `true` (optional).
- `PALACE_CELERY_RESULT_BACKEND_MAX_RETRIES`: The maximum number of times a result-backend write is retried when
    `PALACE_CELERY_RESULT_BACKEND_ALWAYS_RETRY` is enabled. The default is `3` (optional).

We support overriding a number of other Celery settings via environment variables, but in most cases
the defaults should be sufficient. The full list of settings can be found in
[`service/celery/configuration.py`](src/palace/manager/service/celery/configuration.py).

#### Redis

We use Redis as the caching layer for the application. Although you can use the same Redis database for both
Celery and caching, we recommend that you use a separate database for each purpose to avoid conflicts.

- `PALACE_REDIS_URL`: The URL of the Redis instance to use for caching (**required**).
    - For example:
        ```sh
        export PALACE_REDIS_URL="redis://localhost:6379/1"
        ```
- `PALACE_REDIS_KEY_PREFIX`: The prefix to use for keys stored in the Redis instance. The default is `palace`.
    This is useful if you want to use the same Redis database for multiple Circulation Manager instances (optional).
- `PALACE_REDIS_HEALTH_CHECK_INTERVAL`: How often, in seconds, an idle Redis connection is health-checked
    (PINGed) before reuse, so a connection left stale by a Redis restart is transparently re-established
    rather than failing a command. The default is `30` (optional).

#### General

- `PALACE_BASE_URL`: The base URL of the application. Used to create absolute links. (optional)
- `PALACE_PERIODICALS_ENABLED`: Whether periodicals (magazines, journals, newspapers) are shown to
   patrons. Defaults to `false`. Periodicals are imported and added to the search index whatever this
   is set to; it decides only whether a feed or a search may return them, and whether the Periodicals
   entry point is offered. Turning it on therefore takes effect without reindexing anything, but the
   value is read once when a process starts, so every process has to be restarted for a change to
   take effect: the web processes, the scripts processes, and the Celery workers (optional).
   The two steps that follow matter only if periodicals were imported while the setting was off.
   Turning the setting on in an environment before any periodical is imported there avoids both.
   Auto-updating custom lists are refreshed incrementally, so an issue imported while the setting was
   off stays missing from the lists that should hold it, and from any lane built on them. Run
   `bin/custom_list_repopulate` once to rebuild those lists from the whole catalogue. Restart the
   Celery workers before you run it. It only marks the lists; the rebuild happens in a worker, and a
   worker that still has the old value will use the request up and rebuild the list with periodicals
   still hidden, without reporting anything.
   MARC export has the same gap and no script for it. The next full export after the setting goes on
   holds the issues that were skipped, but a library that takes only the delta files never sees them,
   because a delta covers works that changed since that library's last export and turning the setting
   on does not change them. This only matters if periodicals were imported while the setting was off.
   If they were, reset MARC export for each affected library: open its MARC catalog service in the
   admin interface and save a real change to its settings, which queues the reset. A save that
   changes nothing queues nothing, so to keep the settings as they were, change one of them, save,
   change it back, and save again. The next run then sends that library a full export and a
   full-content delta.
- `PALACE_PATRON_WEB_HOSTNAMES`: Only web applications from these hosts can call the endpoints that manage patron
   data, such as loans, holds, and the patron profile. This can be a single hostname (`http://catalog.library.org`)
   or a pipe-separated list of hostnames (`http://catalog.library.org|https://beta.library.org`). You can also set
   this to `*` to allow access from any host, but you must not do this in a production environment—only during
   development (optional). Endpoints that serve public data (catalog feeds, search, work details, the
   authentication document, and operational endpoints like `/version.json`) allow all web origins and do not use
   this setting; on those endpoints, patron-specific results are available only by sending the `Authorization`
   header.
- `PALACE_WEB_CATALOG_DEFAULT_URL`: The URL of the web catalog to send a patron to when the application has no
   better destination. Currently used when a SAML identity provider sends an unsolicited login response: the
   application does not sign the patron in from such a response, but redirects them to this web catalog so they
   can sign in from there. A `RelayState` supplied by the identity provider is used instead when its scheme,
   host, and port match one of the hosts in `PALACE_PATRON_WEB_HOSTNAMES` or a registered library web client (a
   `*` in `PALACE_PATRON_WEB_HOSTNAMES` is never honored here). This is a full URL and may include a path
   (`https://catalog.library.org/lib`). Its host is automatically treated as a patron web host, as if it were
   listed in `PALACE_PATRON_WEB_HOSTNAMES`, so the catalog can call the patron endpoints it needs to sign the
   patron in. If unset, unsolicited login responses without a usable `RelayState` are rejected with an error
   (optional).
- `PALACE_PATRON_WEB_DEFAULT_URL`: **Deprecated. DO NOT USE.** Use `PALACE_WEB_CATALOG_DEFAULT_URL` instead. If
   this is set, a warning is logged. Its value is used only when `PALACE_WEB_CATALOG_DEFAULT_URL` is unset, and
   it will be removed in a future release.

#### Storage Service

The application optionally uses an S3-compatible storage service to store files. To configure the application to use
a storage service, you can set the following environment variables:

- `PALACE_STORAGE_PUBLIC_ACCESS_BUCKET`: Required if you want to use the storage service to serve files directly to
  users. This is the name of the bucket that will be used to serve files. This bucket should be configured to allow
  public access to the files.
- `PALACE_STORAGE_ANALYTICS_BUCKET`: Required if you want to use the storage service to store analytics data.
- `PALACE_STORAGE_ACCESS_KEY`: The access key (optional).
    - If this key is set it will be passed to boto3 when connecting to the storage service.
    - If it is not set boto3 will attempt to find credentials as outlined in their
      [documentation](https://boto3.amazonaws.com/v1/documentation/api/latest/guide/credentials.html#configuring-credentials).
- `PALACE_STORAGE_SECRET_KEY`: The secret key (optional).
- `PALACE_STORAGE_REGION`: The AWS region of the storage service (optional).
- `PALACE_STORAGE_ENDPOINT_URL`: The endpoint of the storage service (optional). This is used if you are using an
  S3-compatible storage service like [minio](https://min.io/).
- `PALACE_STORAGE_URL_TEMPLATE`: The URL template to use when generating URLs for files stored in the storage service
  (optional).
    - The default value is `https://{bucket}.s3.{region}.amazonaws.com/{key}`.
    - The following variables can be used in the template:
        - `{bucket}`: The name of the bucket.
        - `{key}`: The key of the file.
        - `{region}`: The region of the storage service.

#### Reporting

- `PALACE_REPORTING_NAME`: A name used to identify the Circulation Manager instance associated with generated reports (optional).
- `PALACE_GOOGLE_DRIVE_SERVICE_INFO_JSON`: A JSON string containing a Google Drive service account configuration (optional).
  - See [Creating service account credentials](https://developers.google.com/workspace/guides/create-credentials#service-account)
- `PALACE_GOOGLE_DRIVE_PARENT_FOLDER_ID`: The ID for a Google Drive Parent Folder/Shared Drive (optional).
  - For example, given the Google Drive folder at `https://drive.google.com/drive/u/1/folders/0AGtlKYStJaC3Uk9PVZ`,
  `0AGtlKYStJaC3Uk9PVZ` (not a real folder ID) is the value that should be assigned to this environment variable.

#### Logging

The application uses the [Python logging](https://docs.python.org/3/library/logging.html) module for logging. Optionally
logs can be configured to be sent to AWS CloudWatch logs. The following environment variables can be used to configure
the logging:

- `PALACE_LOG_LEVEL`: The log level to use for the application. The default is `INFO`.
- `PALACE_LOG_VERBOSE_LEVEL`: The log level to use for particularly verbose loggers. Keeping these loggers at a
  higher log level by default makes it easier to troubleshoot issues. The default is `WARNING`.
- `PALACE_LOG_CLOUDWATCH_ENABLED`: Enable / disable sending logs to CloudWatch. The default is `false`.
- `PALACE_LOG_CLOUDWATCH_REGION`: The AWS region of the CloudWatch logs. This must be set if using CloudWatch logs.
- `PALACE_LOG_CLOUDWATCH_GROUP`: The name of the CloudWatch log group to send logs to. Default is `palace`.
- `PALACE_LOG_CLOUDWATCH_STREAM`: The name of the CloudWatch log stream to send logs to. Default is
  `{machine_name}/{program_name}/{logger_name}/{process_id}`. See
  [watchtower docs](https://github.com/kislyuk/watchtower#log-stream-naming) for details.
- `PALACE_LOG_CLOUDWATCH_INTERVAL`: The interval in seconds to send logs to CloudWatch. Default is `60`.
- `PALACE_LOG_CLOUDWATCH_CREATE_GROUP`: Whether to create the log group if it does not exist. Default is `true`.
- `PALACE_LOG_CLOUDWATCH_ACCESS_KEY`: The access key to use when sending logs to CloudWatch. This is optional.
    - If this key is set it will be passed to boto3 when connecting to CloudWatch.
    - If it is not set boto3 will attempt to find credentials as outlined in their
      [documentation](https://boto3.amazonaws.com/v1/documentation/api/latest/guide/credentials.html#configuring-credentials).
- `PALACE_LOG_CLOUDWATCH_SECRET_KEY`: The secret key to use when sending logs to CloudWatch. This is optional.

#### Firebase Cloud Messaging

For Firebase Cloud Messaging (FCM) support (e.g., for notifications), `one` (and only one) of the following should be set:
- `PALACE_FCM_CREDENTIALS_JSON` - the JSON-format Google Cloud Platform (GCP) service account key  or
- `PALACE_FCM_CREDENTIALS_FILE` - the name of the file containing that key.

```sh
export PALACE_FCM_CREDENTIALS_JSON='{"type":"service_account","project_id":"<id>", "private_key_id":"f8...d1", ...}'
```

...or...

```sh
export PALACE_FCM_CREDENTIALS_FILE="/opt/credentials/fcm_credentials.json"
```

The FCM credentials can be downloaded once a Google Service account has been created.
More details in the [FCM documentation](https://firebase.google.com/docs/admin/setup#set-up-project-and-service-account)

#### QuickSight Dashboards

For generating QuickSight dashboard links, the following environment variable is required:

- `PALACE_QUICKSIGHT_AUTHORIZED_ARNS` - A dictionary of the format `"<dashboard name>": ["arn:aws:quicksight:...",...]`
  where each QuickSight dashboard gets assigned an arbitrary "name" and a list of "authorized ARNs".
  The first of the "authorized ARNs" is always considered as the `InitialDashboardID` when creating an embed URL
  for the respective "dashboard name".

#### Support Contact URL

Setting this value causes a help link to be displayed on the admin web client page footer and with the sign in dialog.

```sh
export PALACE_ADMINUI_SUPPORT_CONTACT_URL=mailto:helpdesk@example.com
```

#### Analytics

Local analytics are enabled by default. S3 analytics can be enabled using the following environment variable:

- `PALACE_S3_ANALYTICS_ENABLED`: A boolean value to enable or disable S3 analytics. The default is `false`.

#### Email

To use features that require sending emails (for example, to reset passwords for logged-out users), you will need
a working SMTP server and must set the following environment variables:

- `PALACE_MAIL_SERVER`: The SMTP server to use. Required if you want to send emails.
- `PALACE_MAIL_PORT`: The port of the SMTP server. Default: `25` (optional).
- `PALACE_MAIL_USERNAME`: The username to use when connecting to the SMTP server (optional).
- `PALACE_MAIL_PASSWORD`: The password to use when connecting to the SMTP server (optional).
- `PALACE_MAIL_SENDER`: The email address to use as the sender of emails (optional).

#### SAML

SAML Service Provider (SP) metadata and/or private key values may be defined via environment variables by either:
- (1) indirectly, by providing the name of a file containing the value (variables ending in `_FILE`); or
- (2) directly, by providing the value (variables NOT ending in `_FILE`);
but not both. It is an error to set both a file-based *and* a value-based variable for the same property.

These values are optional, as they currently may be set per SAML patron authentication integration via the
Administrative Interface. When both an environment variable setting and an Administrative Interface setting
are present for either or both of these properties, the Administrative Interface value will be used.

NOTE: You are strongly encouraged to move to environment-based configuration for both the SP metadata and its
associated private key, as we intend to remove the Administrative Interface configuration option for these
settings in the future.

- `PALACE_SAML_SP_PRIVATE_KEY_FILE`: Path to SP private key file
- `PALACE_SAML_SP_PRIVATE_KEY`: Inline SP private key content

- `PALACE_SAML_SP_METADATA_FILE`: Path to SP metadata XML file
- `PALACE_SAML_SP_METADATA`: Inline SP metadata XML content

When SP metadata declares more than one `AssertionConsumerService` endpoint, only one of them is named in
the authentication requests we send. The following variable sets the site-wide default rule for choosing it,
which applies to any SAML integration that leaves its own "IdP: Expected SP ACS Endpoint"
setting unset in the Administrative Interface. An integration that does set it overrides this default, and
clearing that setting returns the integration to this default.

- `PALACE_SAML_SP_ACS_SELECTION_POLICY`: One of
  - `first_index` (the default): use the endpoint with the lowest `index`, ignoring `isDefault`.
  - `metadata_default`: use the endpoint marked `isDefault="true"`, falling back to the lowest `index`.
  - `defer_to_idp`: name no endpoint, leaving the identity provider to use whichever one it has registered.

Whichever policy ends up in effect for an integration determines the endpoint named in its authentication
requests, and identity providers are registered against a specific endpoint. Changing the effective policy
is therefore a coordinated configuration change with the identity provider rather than a preference. An
unrecognized value here is ignored: it is logged as an error and the built-in default (`first_index`) is
used instead.

When a SAML identity provider sends an unsolicited login response (for example, from an app launcher tile), the
patron is redirected to a web catalog (see `PALACE_WEB_CATALOG_DEFAULT_URL`). The redirect can ask the catalog to
promote the libraries that use the patron's SAML integration, to make them easier to find. Each integration decides
whether to allow this, and what label is sent for those libraries, with its "Web Catalog" settings in the
Administrative Interface. The following variables override the built-in site-wide defaults for an integration
that leaves those settings unset. An integration that does set them overrides these site-wide defaults.

- `PALACE_SAML_ALLOW_PROMOTION`: `true` to allow the web catalog to promote an integration's libraries, or
  `false` (the default) to not allow it.
- `PALACE_SAML_ACCEPT_RELAY_STATE_PROMOTE_LABEL`: `true` to accept a `promoteLabel` query parameter in the
  `RelayState` that the identity provider sends (which some identity providers call the start URL) in place of the
  integration's promote label, or `false` (the default) to ignore it.

An unrecognized value for either variable is ignored: it is logged as an error and the built-in default (`false`)
is used instead.

#### DeMarque WebReader

For DeMarque WebReader JWT authentication, the following environment variables can be configured. All are
optional—if not configured, the system falls back to regular streaming fulfillment. Contact DeMarque for
more information about the WebReader and its usage.

- `PALACE_DEMARQUE_WEBREADER_ISSUER_URL`: JWT issuer URL (must be whitelisted by DeMarque).
- `PALACE_DEMARQUE_WEBREADER_JWK_FILE`: Path to an Ed25519 private key JWK file (JSON format).
- `PALACE_DEMARQUE_WEBREADER_JWK`: Inline Ed25519 private key JWK (JSON string).
  Takes precedence over `JWK_FILE` if both are set.

The JWK must be an Ed25519 key with a `kid` (key ID) field and the private key component (`d`).

Optional display settings for the WebReader:

- `PALACE_DEMARQUE_WEBREADER_LANGUAGE`: Preferred UI language in BCP-47 format (default: `en`).
- `PALACE_DEMARQUE_WEBREADER_SHOWCASE_TTS`: Display text-to-speech in primary actions (default: `false`).
- `PALACE_DEMARQUE_WEBREADER_ALLOW_OFFLINE`: Enable offline reading mode (default: `false`).

## Running the Application

uv manages the project's virtual environment for you. The first time you run `uv sync` (or any
`uv run` command) uv will create a `.venv/` directory in the project root using the Python version
specified in `pyproject.toml`, and install the project's dependencies into it.

Install all dependencies (including both `dev` and `ci` groups):

```sh
uv sync --all-groups
```

Install only the production dependencies (no dev group):

```sh
uv sync --no-dev
```

Run the application with:

```sh
uv run python app.py
```

Check that there is now a web server listening on port `6500`:

```sh
curl http://localhost:6500/
```

You can start a celery worker with:

```sh
uv run celery -A "palace.manager.celery.app" worker --concurrency 1 --pool solo --beat
```

### The Admin Interface

#### Access

By default, the application is configured to provide a built-in version of the [admin web interface](https://github.com/ThePalaceProject/circulation-admin).
The admin interface can be accessed by visiting the `/admin` endpoint:

```sh
# On Linux
xdg-open http://localhost:6500/admin/

# On MacOS
open http://localhost:6500/admin/
```

If no existing users are configured (which will be the case if this is a fresh instance of the application), the
admin interface will prompt you to specify an email address and password that will be used for subsequent logins.
Extra users can be configured later.

#### Creating A Library

Navigate to `System Configuration → Libraries` and click _Create new library_. You will be prompted to enter various
details such as the name of the library, a URL, and more. For example, the configuration for a hypothetical
library, _Hazelnut Peak_, might look like this:

![.github/readme/library.png](.github/readme/library.png)

Note that the _Patron support email address_ will appear in OPDS feeds served by the application, so make sure
that it is an email address you are happy to make public.

At this point, the _library_ exists but does not contain any _collections_ and therefore won't be of much use to anyone.

#### Adding Collections

Navigate to `System Configuration → Collections` and click _Create new collection_. You will prompted to enter
details that will be used to source the data for the collection. A good starting point, for testing purposes,
is to use an open access OPDS feed as a data source. The
[Open Bookshelf](https://palace-bookshelf-opds2.dp.la/v1/publications) is a good example of such a feed. Enter the
following details:

![.github/readme/collection.png](.github/readme/collection.png)

Note that we associate the collection with the _Hazelnut Peak_ library by selecting it in the `Libraries` drop-down.
A collection can be associated with any number of libraries.

##### Importing

At this point, we have a library named _Hazelnut Peak_ configured to use the _Palace Bookshelf_ collection we created.
It's now necessary to tell the application to start importing books from the OPDS feed. When the application is
running inside a Docker image, the image is typically configured to execute various import operations on a regular
schedule using `celery`. Because we're running the application from the command-line for development purposes, we
need to execute these operations ourselves manually. In this particular case, we need to execute the `opds_import_monitor`:

```sh
(circ) $ ./bin/opds_import_monitor
{"host": "hazelnut",
 "app": "simplified",
 "name": "OPDS Import Monitor",
 "level": "INFO",
 "filename": "opds_import.py",
 "message": "[Palace Bookshelf] Following next link: http://openbookshelf.dp.la/lists/Open%20Bookshelf/crawlable",
 "timestamp": "2022-01-17T11:52:35.839978+00:00"}
...
```

The command will cause the application to crawl the configured OPDS feed and import every book in it. At the time
of writing, this command will take around an hour to run the first time it is executed, but subsequent executions
complete in seconds. Please wait for the import to complete before continuing!

When the import has completed, the books are imported but no OPDS feeds will have been generated, and no search
service has been configured.

#### Configuring Search

Navigate to `System Configuration → Search` and add a new search configuration. The required URL is
the URL of the [OpenSearch instance configured earlier](#opensearch):

![OpenSearch](.github/readme/search.png)

#### Generating Search Indices

As with the collection [configured earlier](#adding-collections), the application depends upon various operations
being executed on a regular schedule to generate search indices. Because we're running the application from
the local command-line, we need to execute those operations manually:

```sh
./bin/search_index_clear
./bin/search_index_refresh
```

Neither of the commands will produce any output if the operations succeed.

#### Generating OPDS Feeds

When the collection has finished [importing](#importing), we are required to generate OPDS feeds. Again,
this operation is configured to execute on a regular schedule in the Docker image, but we'll need to execute
it manually here:

```sh
./bin/opds_entry_coverage
```

The command will produce output indicating any errors.

Navigating to `http://localhost:6500/` should show an OPDS feed containing various books:

![Feed](.github/readme/feed.png)

#### Troubleshooting

The `./bin/repair/where_are_my_books` command can produce output that may indicate why books are not appearing
in OPDS feeds. A working, correctly configured installation, at the time of writing, produces output such as this:

```sh
(circ) $ ./bin/repair/where_are_my_books
Checking library Hazelnut Peak
 Associated with collection Palace Bookshelf.
 Associated with 171 lanes.

0 feeds in cachedfeeds table, not counting grouped feeds.

Examining collection "Palace Bookshelf"
 7838 presentation-ready works.
 0 works not presentation-ready.
 7824 works in the search index, expected around 7838.
```

We can see from the above output that the vast majority of the books in the _Open Bookshelf_ collection
were indexed correctly.

### Sitewide Settings

Some settings have been provided in the admin UI that configure or toggle various functions of the Circulation Manager.
These can be found at `/admin/web/config/SitewideSettings` in the admin interface.

#### Push Notification Status

This setting is a toggle that may be used to turn on or off the ability for the system
to send Loan and Hold reminders to the mobile applications.

## Scheduled Jobs

The Palace Manager has a number of background jobs that are scheduled to run at regular intervals. This
includes all import and reaper jobs, as well as other necessary background tasks such as maintaining
the search index and feed caches.

Jobs are scheduled via `celery`. The `celery` jobs are defined in the `src/palace/manager/celery/tasks/`
module, and their schedules are configured in the Celery beat schedule
(`src/palace/manager/service/celery/celery.py`).

## Startup Tasks

Startup tasks are one-time jobs that run automatically on the first application start after a
deployment. They are useful when new code requires a Celery task to be dispatched, a cache to be
invalidated, or other post-deployment work that doesn't belong in a database migration.

Each task is a Python file in `startup_tasks/` at the project root that defines a `run()` function.
The function receives the application's services container, a database session, and a logger, giving
it access to Redis, search, Celery dispatch, and any other service it needs. Startup tasks run under
a database advisory lock and block application startup, so they should complete quickly. For heavy
work, return a Celery `Signature` from `run()` to dispatch the work asynchronously rather than doing
it inline.

The filename becomes the task key (e.g. `2026_02_10_force_harvest.py` → key
`2026_02_10_force_harvest`). On each container start, the initialization script discovers all task
files, checks the `startup_tasks` database table for previously executed keys, and runs any new ones.
The process is idempotent — each task runs only once.

### Creating a Startup Task

Use the provided scaffolding command:

```sh
palace-startup-task "force harvest opds for distributors"
```

This creates a dated file like `startup_tasks/2026_02_10_force_harvest_opds_for_distributors.py`
with a template. Implement the `run()` function in the generated file. The function can optionally
return a Celery `Signature`; if it does, the Celery task will be queued and its task ID will be
logged.

## Code Style

Code style on this project is linted using [pre-commit](https://pre-commit.com/). This Python application is included
in our `pyproject.toml` file, so if you have the application's requirements installed it should be available. pre-commit
runs automatically on each push and PR via our [CI system](#continuous-integration).

You can run it manually on all files with the command: `pre-commit run --all-files`.

You can also set it up so that it runs automatically for you on each commit. Running the command `pre-commit install`
will install the pre-commit script in your local repository's git hooks folder, so that pre-commit runs automatically
on each commit.

### Configuration

The pre-commit configuration file is named [`.pre-commit-config.yaml`](.pre-commit-config.yaml). This file configures
the different lints that pre-commit runs.

### Linters

#### Built in

Pre-commit ships with a [number of lints](https://pre-commit.com/hooks.html) out of the box, we are configured to use:
- `trailing-whitespace` - trims trailing whitespace.
- `end-of-file-fixer` - ensures that a file is either empty, or ends with one newline.
- `check-yaml` - checks yaml files for parseable syntax.
- `check-json` - checks json files for parseable syntax.
- `check-ast` - simply checks whether the files parse as valid python.
- `check-shebang-scripts-are-executable` - ensures that (non-binary) files with a shebang are executable.
- `check-executables-have-shebangs` -  ensures that (non-binary) executables have a shebang.
- `check-merge-conflict` - checks for files that contain merge conflict strings.
- `check-added-large-files` - prevents giant files from being committed.
- `mixed-line-ending` - replaces or checks mixed line ending.

#### Black

We lint using the [black](https://black.readthedocs.io/en/stable/) code formatter, so that all of our code is formatted
consistently.

#### isort

We lint to make sure our imports are sorted and correctly formatted using [isort](https://pycqa.github.io/isort/). Our
isort configuration is stored in our [tox.ini](tox.ini) which isort automatically detects.

#### autoflake

We lint using [autoflake](https://pypi.org/project/autoflake/) to flag and remove any unused import statement. If an
unused import is needed for some reason it can be ignored with a `#noqa` comment in the code.

## Continuous Integration

This project runs all the unit tests through Github Actions for new pull requests and when merging into the default
`main` branch. The relevant file can be found in `.github/workflows/test-build.yml`. When contributing updates or
fixes, it's required for the test Github Action to pass for all Python 3 environments. Run the `tox` command locally
before pushing changes to make sure you find any failing tests before committing them.

For each push to a branch, CI also creates a docker image for the code in the branch. These images can be used for
testing the branch, or deploying hotfixes.

To install the tools used by CI run:

```sh
uv sync --only-group ci
```

## Testing

The Github Actions CI service runs the unit tests against Python 3.12, 3.13, and 3.14 automatically using
[tox](https://tox.readthedocs.io/en/latest/).

Tox has an environment for each python version, the module being tested, and an optional `-docker` factor that will
automatically use docker to deploy service containers used for the tests. You can select the environment you would like
to test with the tox `-e` flag.

### Factors

When running tox without an environment specified, it tests using all supported Python versions
with service dependencies running in docker containers.

#### Python version

| Factor | Python Version |
|--------|----------------|
| py312  | Python 3.12    |
| py313  | Python 3.13    |
| py314  | Python 3.14    |

All of these environments are tested by default when running tox. To test one specific environment you can use the `-e`
flag.

Test Python 3.12

```sh
tox -e py312
```

You need to have the Python versions you are testing against installed on your local system. `tox` searches the system
for installed Python versions, but does not install new Python versions. If `tox` doesn't find the Python version its
looking for it will give an `InterpreterNotFound` errror.

If you need to install missing Python versions, you can use `uv python install <version>` or
[pyenv](https://github.com/pyenv/pyenv) to manage multiple Python installations.

#### Docker

If you install `tox-docker` tox will take care of setting up all the service containers necessary to run the unit tests
and pass the correct environment variables to configure the tests to use these services. Using `tox-docker` is not
required, but it is the recommended way to run the tests locally, since it runs the tests in the same way they are run
on the Github Actions CI server. `tox-docker` is automatically included when installing the `ci` dependency group.

The docker functionality is included in a `docker` factor that can be added to the environment. To run an environment
with a particular factor you add it to the end of the environment.

Test with Python 3.12 using docker containers for the services.

```sh
tox -e "py312-docker"
```

### Local Services

If you already have OpenSearch or PostgreSQL running locally, you can use them instead by setting the
following environment variables:

- `PALACE_TEST_DATABASE_URL`
- `PALACE_TEST_SEARCH_URL`

Make sure the ports and usernames are updated to reflect the local configuration.

```sh
# Set environment variables
export PALACE_TEST_DATABASE_URL="postgresql://simplified_test:test@localhost:9005/simplified_circulation_test"
export PALACE_TEST_SEARCH_URL="http://localhost:9200"

# Run tox
tox -e "py312"
```

The tests assume that they have permission to create and drop databases. They connect to the
provided database URL and create a new database for each test run. If the user does not have permission
to create and drop databases, the tests will fail. You can disable this behavior by setting the
`PALACE_TEST_DATABASE_CREATE_DATABASE` environment variable to `false`.

Setting `PALACE_TEST_DATABASE_EXTERNAL_SCHEMA` to `true` tells the tests that the schema has already
been applied to the provided database (by the current code), so the fixtures use that schema as-is,
without dropping and recreating it from the current models. With database creation left enabled (the
default), each worker clones the provided database as a template into its own per-worker database, so
the suite can still run in parallel. This is how the backwards-compatibility CI check runs a previous
release's tests against a schema built by the current code. If you additionally set
`PALACE_TEST_DATABASE_CREATE_DATABASE` to `false`, the provided database is used directly, which
requires the tests to be run serially.

### Override `pytest` Arguments

If you wish to pass additional arguments to `pytest`, you can do so through `tox`. Every argument passed after a `--` to
the `tox` command line will be passed to `pytest`, overriding the default.

Only run the `service` tests with Python 3.12 using docker.

```sh
tox -e "py312-docker" -- tests/manager/service
```

### Environment Variables

When testing Celery tasks, it can be useful to set the `PALACE_TEST_CELERY_WORKER_SHUTDOWN_TIMEOUT` environment variable
to a higher value than the default of 30 seconds, so you are able to set breakpoints in the worker code and debug it.
This value is interpreted as the number of seconds to wait for the worker to shut down before killing it. If you set
this value to `none` or (empty string), timeouts will be disabled.

```sh
export PALACE_TEST_CELERY_WORKER_SHUTDOWN_TIMEOUT=""
```

### Coverage Reports

Code coverage is tracked with [`pytest-cov`](https://pypi.org/project/pytest-cov/), but it is **opt-in**: tests run
without coverage by default (which is faster), and coverage is only measured when you pass `--cov` to `pytest`. Add
`--cov-report=xml` as well to produce the XML report that Codecov consumes.

When the tests are run with GitHub Actions, coverage is collected on **only the Python 3.14 job** — the first version
where [`coverage.py`](https://coverage.readthedocs.io/) uses the faster `sys.monitoring` core while still measuring
branch coverage. That job uploads the report to [codecov](https://about.codecov.io/), and the results are added to the
relevant pull request.

When running locally, enable coverage with `--cov` and then collect the results from each individual run into a combined
HTML report using the `report` tox environment. This can be run on its own after running the tests, or as part of the
tox environment selection.

```shell
# Run the tests under Python 3.12 with coverage enabled, using Docker
# containers for dependencies, then combine the results into an HTML report
tox -e "py312-docker,report" -- --cov tests
```

## Usage with Docker

Check out the [Docker README](/docker/README.md) in the `/docker` directory for in-depth information on optionally
running and developing the Circulation Manager locally with Docker, or for deploying the Circulation Manager with
Docker.

## Performance Profiling

There are three different profilers included to help measure the performance of the application. They can each be
enabled by setting environment variables while starting the application.

### AWS XRay

#### Environment Variables

- `PALACE_XRAY`: Set to enable X-Ray tracing on the application.
- `PALACE_XRAY_NAME`: The name of the service shown in X-Ray for these traces.
- `PALACE_XRAY_ANNOTATE_`: Any environment variable starting with this prefix will be added to the trace as an
  annotation.
    - For example, setting `PALACE_XRAY_ANNOTATE_KEY=value` will set the annotation `key=value` on all X-Ray traces sent
    from the application.
- `PALACE_XRAY_INCLUDE_BARCODE`: If this environment variable is set to `true`, the tracing code will try to include
  the patron's barcode in the user parameter of the trace, if a barcode is available.

Additional environment variables are provided by the
[X-Ray Python SDK](https://docs.aws.amazon.com/xray/latest/devguide/xray-sdk-python-configuration.html#xray-sdk-python-configuration-envvars).

### cProfile

This profiler uses the
[werkzeug `ProfilerMiddleware`](https://werkzeug.palletsprojects.com/en/2.0.x/middleware/profiler/)
to profile the code. This uses the
[cProfile](https://docs.python.org/3/library/profile.html#module-cProfile)
module under the hood to do the profiling.

#### Environment Variables

- `PALACE_CPROFILE`: Profiling will be enabled if this variable is set. The saved profile data will be available at the
  path specified in the environment variable.
- The profile data will have the extension `.prof`.
- The data can be accessed using the
[`pstats.Stats` class](https://docs.python.org/3/library/profile.html#the-stats-class).
- Example code to print details of the gathered statistics:
  ```python
  import os
  from pathlib import Path
  from pstats import SortKey, Stats

  path = Path(os.environ.get("PALACE_CPROFILE"))
  for file in path.glob("*.prof"):
      stats = Stats(str(file))
      stats.sort_stats(SortKey.CUMULATIVE, SortKey.CALLS)
      stats.print_stats()
  ```

### PyInstrument

This profiler uses [PyInstrument](https://pyinstrument.readthedocs.io/en/latest/) to profile the code.

#### Profiling tests suite

PyInstrument can also be used to profile the test suite. This can be useful to identify slow tests, or to identify
performance regressions.

To profile the test suite, run the following command:

```sh
pyinstrument -m pytest --no-cov -n 0 tests
```

#### Environment Variables

- `PALACE_PYINSTRUMENT`: Profiling will be enabled if this variable is set. The saved profile data will be available at the
  path specified in the environment variable.
    - The profile data will have the extension `.pyisession`.
    - The data can be accessed with the
    [`pyinstrument.session.Session` class](https://pyinstrument.readthedocs.io/en/latest/reference.html#pyinstrument.session.Session).
    - Example code to print details of the gathered statistics:
      ```python
      import os
      from pathlib import Path

      from pyinstrument.renderers import HTMLRenderer
      from pyinstrument.session import Session

      path = Path(os.environ.get("PALACE_PYINSTRUMENT"))
      for file in path.glob("*.pyisession"):
          session = Session.load(file)
          renderer = HTMLRenderer()
          renderer.open_in_browser(session)
      ```

### Other Environment Variables

- `SIMPLIFIED_SIRSI_DYNIX_APP_ID`: The Application ID for the SirsiDynix Authentication API (optional)

## Acknowledgments

Palace Manager is based on the NYPL [Library Simplified](http://www.librarysimplified.org/) Circulation Manager project
