
# About RESTerville
RESTerville is a cloud-native data automation software which has been developed specifically for geospatial workflows. Development and licensing of the initial offering is currently wrapping up. Once complete, this brand new toolkit will be made public and open source forever. Our committment to you is that all features, once tested vetted by the developer community, will be made available to everyone -- without any hidden costs or premium versions. Open source software is the foundation of what we've built in RESTerville. As such, we want to share what has helped us so that it may in turn help you!

Once we complete feature testing, we'll make the repository publicly accessible and create training videos. They'll be free for you to use for as long as you need it. It's our gift to you.

# GETTING STARTED FROM SOURCE
#### Clone the repository
`git clone https://github.com/geoace/resterville.git`

#### Create a copy of the .env-template file and modify it according to your needs
`cp env/.env-template env/.env && chmod 600 env/.env`

`nano env/.env`

#### Add bucket credentials as needed

#### Build the image
`docker build -t resterville .`

#### Run the container, adding in postgresql connection strings (shown here as environment variables) and credentials (shown here as volumes) as needed
```shell
docker run -d -p 8080:8080 --env-file ./env/.env \
-e PG_CONNECTION="dbname='my_db' user='viewer' host='localhost' port='5432' password='super!secret';dbname='my_db2' user='superuser_1' host='localhost' port='5432' password='superb!secret'" \
-v /home/linux_user/resterville/env/credentials.json:/app/env/credentials.json \
resterville
```

# GETTING STARTED FROM THE CLOUD (GCP example; Video tutorial coming as funding allows)
## SET UP INSTRUCTIONS
Create a Project...

#### Bucket
1. Go to cloud storage
2. Name, region preference, etc. (I generally just add a name like "agol_backups" and keep defaults)
3. Do NOT enforce public access prevention (gives option to share things publicly as desired)

#### Set up Bucket Administrator Service Account
4. Go to IAM & Admin
5. Service Accounts > Create Service Account
6. Service Account Name: bucket-admin
7. Assign roles to bucket-admin service account: Storage Admin, Storage Folder Admin, Storage Object Admin, Storage Object Viewer
8. Click on service account > keys > add key > json (downloads to your computer)

#### Load key into GCP secret manager
9. If needed, add API
10. Create secret (give it a name)
11. Upload recently-created json file (see step 5 above)
12. Create Secret

#### Artifact Registry
13. Activate cloud shell and run the following commands (change region and project name as appropriate)
```shell
docker pull geoace/resterville:latest
docker tag geoace/resterville:latest REGION-docker.pkg.dev/PROJECT_NAME/gcf-artifacts/resterville:latest
docker push REGION-docker.pkg.dev/PROJECT_NAME/gcf-artifacts/resterville
```
#### Cloud Run
14. Create Service
15. Select "Artifact Registry" radio button
16. Press the "Select" button and navigate to your newly-pushed container in the docker registry
17. Fill out region, authentication, allocation, etc. NOTE: We recommend at least 4 GB memory and 2 CPUs (scale up if moving very large data volumes)
18. Variables should be filled out according to what tools you plan on using. 
    - For ArcGIS workflows, ensure ARCGIS_CLIENT_ID, ARCGIS_PORTAL_URL, ARCGIS_CLIENT_SECRET, ARCGIS_PASSWORD, and ARCGIS_USER are set (if ARCGIS_PORTAL_URL is left blank, it will default to arcgis.com). 
    - If using postgresql, then fill out PG_CONNECTION information (see documentation for format). - - If backing up to a GCP Bucket, then ensure GOOGLE_APPLICATION_CREDENTIALS are mounted to app/secrets (see photos). 
    - When using the BUCKET variable on setup, all Bucket-related workflows will default to the provided bucket when the optional parameter is not provided. 
    - API-KEY will be the passcode required to request workflows from the server, so keep it safe! We recommend storing all sensitive information in secret manager. 
19. Deploy and visit the GCP-provided HTTPS URL. If you see the RESTerville logo, you're good to go!

# Calling the API
Send the API key in the `X-API-Key` header. The `api_key` query or form parameter still works, but anything in the query string is recorded in Cloud Run's request logs.

```shell
curl -H "X-API-Key: $API_KEY" \
  "https://YOUR-SERVICE.run.app/agol2pg?service=db_user&table=my_table&oid=id&url=https://services.arcgis.com/.../FeatureServer/0"
```

Responses are streamed, so the HTTP status is 200 once the job starts. The last line is `__EXIT_CODE__=0` on success and `__EXIT_CODE__=1` on failure. Check that line, not the status code.

`/agol2pg` names (`table`, `schema`, `oid`, `geometry_name`) must be lowercase letters, digits and underscores, because ogr2ogr lowercases the names it creates. The `oid` column is created by ogr2ogr and must not match a field already in the service. If a table already exists without that column, drop it (and its `_attach` table) and re-run.

ArcGIS tokens are only sent to ArcGIS Online, `ARCGIS_PORTAL_URL`, and hosts listed in `ARCGIS_TOKEN_HOSTS`.

## /agol2agol
Copies features from one ArcGIS layer or table to another (ArcGIS Online or Enterprise, either direction) over REST, with no database in between.

```shell
curl -H "X-API-Key: $API_KEY" -X POST "https://YOUR-SERVICE.run.app/agol2agol" \
  --data-urlencode "source_url=https://services1.arcgis.com/.../FeatureServer/0" \
  --data-urlencode "target_url=https://services2.arcgis.com/.../FeatureServer/0" \
  --data-urlencode "where=STATUS='Active'" \
  -d mode=upsert -d upsert_key=FACILITYID -d attachments=yes -d dry_run=yes
```

| Parameter | Default | |
|---|---|---|
| `source_url`, `target_url` | required | Layer URLs (`.../FeatureServer/0`). Must be different layers. |
| `source_auth` | `auto` | `auto` reads anonymously and uses the `default` profile only if the service asks for a token. `none`, or a profile name to always send that profile's token. |
| `target_auth` | `default` | Profile used to edit the target. The target is always written with a token. |
| `where`, `objectIds`, `geometry`, `geometryType`, `inSR`, `spatialRel`, `distance`, `units`, `time`, `gdbVersion`, `historicMoment`, `datumTransformation`, `sqlFormat` | `where=1=1` | Source filter, passed to the source layer's `/query` as-is (same names and formats as the REST API). Can also be sent together as a JSON object in `query`. |
| `mode` | `append` | `append`, `truncate` (delete target features matching `target_where`, then add), or `upsert` (update features whose `upsert_key` matches, add the rest). |
| `upsert_key` | | Target field name(s), comma-separated, matched against the values copied from the source. |
| `delete_missing` | `no` | Upsert only: delete target features in scope whose key is not in the source result. Skipped if any read or write failed. |
| `target_where` | `1=1` | Scope on the target for `truncate`, upsert matching and `delete_missing`. |
| `field_map` | | JSON `{"SOURCE_FIELD": "TARGET_FIELD"}`; `null` skips a field. Other fields match by name, case-insensitively. |
| `exclude` | | Comma-separated source fields to skip. |
| `static_values` | | JSON `{"TARGET_FIELD": value}` written on every feature, e.g. `{"SOURCE_SYSTEM": "County"}`. |
| `attachments` | `no` | Copy attachments. On upsert updates, attachments already on the target (same name and size) are skipped, not duplicated. |
| `preserve_globalids` | `no` | Keep source GlobalIDs (`useGlobalIds`). With upsert, features are matched on GlobalID. |
| `rollback` | `no` | `rollbackOnFailure` for each edit batch. |
| `batch` | `100` | Features per edit request (1 to 2000). Reads are also capped at the source's `maxRecordCount`. |
| `allow_empty` | `no` | `truncate` and `delete_missing` refuse to run when the source query matches nothing, unless this is `yes`. |
| `dry_run` | `no` | Report the field mapping and what would be added, updated and deleted, without editing. |

Geometry is requested in the target layer's spatial reference, so the source server does the reprojection. Geometry types must match; copying into a table drops geometry. Object IDs, editor tracking and other read-only target fields are never written.

Credentials are configured as profiles in the environment, never passed in the request:

| Profile | Variables |
|---|---|
| `default` | `ARCGIS_PORTAL_URL` (default `https://www.arcgis.com`), then `ARCGIS_USER` + `ARCGIS_PASSWORD`, or `ARCGIS_CLIENT_ID` + `ARCGIS_CLIENT_SECRET`, or `ARCGIS_TOKEN` |
| any name, e.g. `city` | the same variables with the name inserted: `ARCGIS_CITY_PORTAL_URL`, `ARCGIS_CITY_USER`, ... plus `ARCGIS_CITY_TOKEN_HOSTS` for federated server hosts that differ from the portal host |

A profile's token is only sent to ArcGIS Online, that profile's portal host and token hosts, `ARCGIS_PORTAL_URL`, and `ARCGIS_TOKEN_HOSTS`. Username/password tokens are requested with `client=referer`; set `ARCGIS_REFERER` if your portal restricts referers.

Not handled: related tables and relationship classes, schema creation (the target layer must exist), and string, domain or length mismatches beyond the warnings printed at the start.

## Run history and daily digest
Every call is recorded under `RUN_LOG_DIR` (default `/app/logs/runs`, one small JSON file per run): endpoint, parameters (keys, tokens and passwords stripped), status (`ok`, `failed`, `aborted` if the stream was cut off, `rejected` for 400s), duration, and the last 40 lines of output. Calls with a wrong API key are not recorded. Mount a volume at `/app/logs` so history survives container restarts (on Cloud Run, a Cloud Storage volume mount works). `RUN_LOG=off` turns recording off; `RUN_LOG_RETENTION_DAYS` (default 30) sets how long it is kept.

Once a day, send the digest: one email listing every failed job from the last 24 hours (a job that failed every hour appears once, with its run times and last output), plus counts per endpoint.

```shell
# cron on the Docker host, 7:05 every morning
5 7 * * * docker exec resterville python -m lib.run_log digest
# or over HTTP (e.g. Cloud Scheduler)
curl -X POST -H "X-API-Key: $API_KEY" https://YOUR-SERVICE/digest
```

`dry_run=yes` (or `--dry_run`) returns the digest without sending it. The digest is sent on clean days too, so a missing email means the service or the scheduler is down; set `DIGEST_SEND_WHEN_CLEAN=no` to send only when something failed.

| Variable | |
|---|---|
| `DIGEST_TO` | Comma-separated recipients |
| `SMTP_HOST`, `SMTP_PORT` | e.g. `smtp.gmail.com`, `587` (STARTTLS). Set `SMTP_SSL=yes` for port 465. |
| `SMTP_USER`, `SMTP_PASSWORD`, `SMTP_FROM` | For Google Workspace, an app password or `smtp-relay.gmail.com` |
| `DIGEST_TZ` | Time zone for times in the email (default `America/New_York`) |
| `DIGEST_NAME` | Name in the subject line (default `RESTerville`), e.g. to tell servers apart |

# Updating dependencies
The image installs `requirements.lock`, which pins every package with hashes. After editing `requirements.txt`, or to pick up security fixes:

```shell
uv pip compile requirements.txt --python-version 3.12 \
  --python-platform x86_64-manylinux_2_28 --generate-hashes -o requirements.lock
```

To move to a newer GDAL, build with `--build-arg GDAL_VERSION=3.13.0` (or change the default in the Dockerfile).

# Tests
```shell
pip install -r requirements.txt pytest
API_KEY=test python -m pytest tests
```

# Function Usage
See API Documentation at https://resterville.org/docs.php#

There are jupyter notebook "body builder" help documents here which help construct POST bodies: https://github.com/geoace/RESTerville_help

# LICENSING

This project is licensed under the GNU General Public License v3.0. See the LICENSE file for more information.

### Third-Party Licenses

- **ArcGIS API for Python**: This project uses the ArcGIS API for Python, which is licensed under the Apache License 2.0. See https://github.com/Esri/arcgis-python-api/blob/master/LICENSE for more details.
- **Google Cloud Components**: This project incorporates work licensed under the Creative Commons Attribution 4.0 International License. See https://creativecommons.org/licenses/by/4.0/ for more details.

### Attribution

- **Google Cloud Components**: This project uses code or data provided by Google, available at https://cloud.google.com/python/docs/reference.






