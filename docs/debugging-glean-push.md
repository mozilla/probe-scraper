# Debugging the Glean push Cloud Function

The `glean-push` Google Cloud Function validates metric and ping changes for a
single Glean commit. Product repositories call it through the reusable
`.github/workflows/glean.yaml` workflow in this repository. The workflow uses
`curl --fail-with-body`, so any non-2xx response fails the caller's job, and
the response body is printed in the job log.

## Deployment and configuration

The function is deployed by `.github/workflows/build-test-deploy.yml` on pushes
to `main` with these settings:

- Name and entry point: `glean-push` / `glean_push`
- Region and runtime: `us-west1` / Python 3.12
- Environment variables: `OUTPUT_BUCKET=gs://probe-scraper-prod-artifacts/` and
  `BOTO_PATH=.gce_boto`
- Timeout and memory: 540 seconds and 2048 MB
- URL: `https://us-west1-moz-fx-data-probe-s-prod-2bc3.cloudfunctions.net/glean-push`

## Request and response

The caller sends a POST request with a JSON object containing `url`, `commit`,
and `branch` strings for the repository being checked.

- `200`: the response says `update published for ...` or
  `update is valid, but not published`, followed by any warning emails in
  `additional messages: ...`.
- `400`: the request body is missing a required key (the message starts with
  `request JSON missing key: ...`), `url`, `commit`, or `branch` is not a string
  (`Error: ... must be a string`), or the configured metrics file is missing
  (`Error: ...`).
- `200` with parser warnings: errors found while parsing metric or ping files,
  and improper files, are reported in the `additional messages: ...` part of
  the response instead of failing the request.
- `500`: the function is missing its `OUTPUT_BUCKET` configuration or another
  server-side error occurs.

## Reading logs

- In the Google Cloud console, open **Cloud Functions > glean-push > Logs**.
  In Logs Explorer, filter with
  `resource.type="cloud_function" resource.labels.function_name="glean-push"`.
- From an authenticated `gcloud` CLI:

  ```console
  gcloud functions logs read glean-push --region=us-west1 --limit=100
  ```

- Check the calling repository's workflow log first when a push fails; it
  contains the HTTP status and the response body returned by the function.

## Testing locally

Start with the unit tests:

```console
pytest tests/test_glean_push.py
```

The tests create temporary Git repositories and a temporary `repositories.yaml`
file, so they do not publish data. To try the handler without cloud storage,
call `glean_push.main` with a mock Flask request, as shown in
`tests/test_glean_push.py::test_missing_metrics_file`.

You can also run the module directly from the repository root:

```console
OUTPUT_BUCKET=gs://your-test-bucket python -m probe_scraper.glean_push \
  '{"url": "https://github.com/example/repo", "commit": "<sha>", "branch": "main"}'
```

Use a disposable test bucket and credentials for local runs; do not point local
runs at the production output bucket.
